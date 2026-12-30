import Std

/- The transcript keeps transport operations separate from their expected
   observations. The Rust driver only gets the first part during replay. -/
namespace Trace

structure Script where
  commands : String
  expected : String := ""
  deriving Inhabited

def start (ids : List Nat) (prediction : Nat → Nat := fun _ => 8) (bytes := 1200) (checks := 0)
    (replay : Nat → Nat := fun _ => 0) : Script :=
  let roster := String.join (ids.map fun i => s!":{i}/{prediction i}/{replay i}")
  ⟨s!"0:{bytes}:{checks}{roster}", ""⟩

def Script.doStep (s : Script) (cmd : String) : Script :=
  { s with commands := s.commands ++ " " ++ cmd }

def Script.read (s : Script) (cmd value : String) : Script :=
  { s.doStep cmd with expected := s.expected ++ " " ++ value }

def Script.write (s : Script) (out : IO.FS.Handle) (label : String) : IO Unit :=
  out.putStrLn s!"{label} {s.commands} |{s.expected}"

def view (sampled known confirmed : Nat) (pending : Option Nat) (completed : Nat)
    (waiting : List Nat) (issued committed : List String) :=
  let restore := (pending.map toString).getD "-"
  let waits := String.join (waiting.map fun i => s!"{i},")
  s!"{sampled}:{known}:{confirmed}:{restore}:{completed}:{waits}:{String.join issued}:{String.join committed}"

/- Directed schedules rebuild every tick from its inputs. This small game
   keeps the whole history so it can find the first changed tick by comparing
   histories, independently of any incremental rollback bookkeeping. -/
structure Game where
  inputs : Array Nat := #[]
  applied : Nat := 0
  sampled : Nat := 0
  delay : Nat := 0
  received : Std.HashMap Nat Nat := {}
  ends : Std.HashMap Nat Nat := {}
  history : List String := []
  /-- Network receipts can arrive while the batch runs. These two fields
      still describe the view incorporated by the last decision. -/
  known : Nat := 0
  waiting : List Nat := []
  settled : Nat := 0
  completed : Nat := 0
  published : Nat := 0
  requested : List Nat := []
  results : Std.HashMap Nat Nat := {}
  finalReports : Nat := 0
  deriving Inhabited

def Game.count (g : Game) (id : Nat) := g.received.getD id 0

structure World where
  script : Script
  ids : List Nat
  depth : Nat → Nat
  replay : Nat → Nat
  checks : Nat
  games : Std.HashMap Nat Game := {}

def World.game (w : World) (i : Nat) := w.games.getD i {}

def World.frame (w : World) (i tick : Nat) : String := Id.run do
  let g := w.game i
  let mut inputs := ""
  let mut changes := ""
  for j in w.ids do
    if g.ends[j]? == some tick then changes := changes ++ s!"L{j},"
    if g.ends[j]?.all (tick < ·) then
      let value := if tick < g.count j then (w.game j).inputs[tick]! else 0
      inputs := inputs ++ s!"{j}={value},"
  let checksum := w.checks != 0 && (tick+1) % w.checks == 0
  return inputs ++ changes ++ (if checksum then "#;" else ";")

abbrev Run := StateT World IO

def run (out : IO.FS.Handle) (label : String) (ids : List Nat) (play : Run Unit)
    (depth : Nat → Nat := fun _ => 8) (bytes := 1200) (checks := 0)
    (replay : Nat → Nat := fun _ => 0) (shortcuts := true) : IO Unit := do
  let mut script := start ids depth bytes checks replay
  -- Directed recovery schedules can route fresh guest copies independently.
  -- This never disables the mandatory upload or Alice's relay.
  if shortcuts then
    for i in ids.erase 0 do
      for j in (ids.erase 0).erase i do
        script := script.read s!"shortcut:{i}:{j}:true" "true"
  let (_, final) ← play.run { script, ids, depth, checks, replay }
  final.script.write out ("@" ++ label)

def act (cmd : String) : Run Unit := modify fun w => { w with script := w.script.doStep cmd }

def observe (cmd value : String) : Run Unit :=
  modify fun w => { w with script := w.script.read cmd value }

def game (i : Nat) : Run Game := return (← get).game i

def update (i : Nat) (f : Game → Game) : Run Unit :=
  modify fun w => { w with games := w.games.insert i (f (w.game i)) }

def applyOutbox (i : Nat) : Run Unit := do
  act s!"apply:{i}"
  update i fun g => { g with applied := g.inputs.size }

def events (i : Nat) (expected := "") := observe s!"events:{i}" ("events:" ++ expected)

def delay (i ticks : Nat) : Run Unit := do
  act s!"delay:{i}:{ticks}"
  update i fun g => { g with delay := ticks }

def inspect (i : Nat) (pending : Option Nat := none) : Run Unit := do
  let w ← get
  let g := w.game i
  let confirmed := min g.settled (g.history.length - w.replay i)
  observe s!"view:{i}" (view g.sampled g.known confirmed pending g.completed g.waiting
    g.history (g.history.take g.published))

/-- A retry offers controls too. Only the first attempt at a tick consumes
    them. These schedules increase delay or keep it fixed. -/
def ask (i value : Nat) (handoff := true) (inspectBatch := true) : Run Unit := do
  let old ← game i
  let tip := old.history.length
  let fresh := old.sampled == tip
  observe s!"ask:{i}:{value}" (toString fresh.toNat)
  if fresh then
    let pad := if old.inputs.isEmpty then 0 else 7
    let inputs := (old.inputs ++ Array.replicate (tip + old.delay - old.inputs.size) pad).push value
    update i fun g => { g with inputs, sampled := tip+1, received := g.received.insert i inputs.size }
  if handoff then applyOutbox i

  let w ← get
  let g := w.game i
  let active := w.ids.filter fun j => !g.ends.contains j
  let known := (active.map g.count).min?.getD 0
  let stop := if tip < known + w.depth i then tip+1 else tip
  let history := (List.range stop).map (w.frame i)
  let common := ((old.history.zip history).takeWhile fun (x, y) => x == y).length
  let start := if common < stop then min common (tip - w.replay i) else stop
  let settled := min known stop
  unless old.settled ≤ common && old.settled ≤ settled && old.published ≤ start do
    throw (IO.userError "changed final input or discarded a required snapshot")
  let waiting := active.filter fun j => i != j && stop ≥ g.count j + w.depth i
  let requested := if w.checks == 0 then [] else
    (List.range' (start+1) (stop-start)).filter fun tick => tick % w.checks == 0
  update i fun v => { v with history, known, waiting, settled, requested }
  if inspectBatch then inspect i (if start < stop then some start else none)

/-- One value can stand for all requested checksums. Supply a list when
    different steps in the same batch must be distinguishable. -/
def finish (i : Nat) (checksum := 0) (handoff := true) (more : List Nat := []) : Run Unit := do
  let w ← get
  let g := w.game i
  let reports := w.checks != 0 && g.finalReports / w.checks < g.settled / w.checks
  let progress := g.completed != g.history.length || reports
  let values := if more.isEmpty then List.replicate g.requested.length checksum else checksum :: more
  unless values.length == g.requested.length do throw (IO.userError "wrong number of checksums")
  let results := (g.requested.zip values).foldl (fun acc (tick, value) => acc.insert tick value) g.results
  let args := String.join (more.map fun n => s!":{n}")
  observe s!"finish:{i}:{checksum}{args}" (toString progress.toNat)
  if handoff then applyOutbox i
  let published := min g.settled (g.history.length - w.replay i)
  update i fun v => { v with completed := g.history.length, published, results, finalReports := g.settled }

def advance (i value : Nat) (inspectBatch := true) (checksum := 0) : Run Unit := do
  ask i value true inspectBatch
  finish i checksum

/-- Flatten accepted runs to one fact per input. The protocol may combine
    runs, but cannot omit an input or publish it twice. -/
def accept (i source n : Nat) : Run Unit := do
  let g ← game i
  let sender ← game source
  unless g.count source ≤ n && n ≤ sender.applied && !g.ends.contains source do
    throw (IO.userError "invalid accepted prefix")
  let facts := String.join ((List.range' (g.count source) (n - g.count source)).map fun k =>
    s!"{source}/{k}={sender.inputs[k]!},")
  observe s!"drain:{i}" ("facts:" ++ facts)
  update i fun v => { v with received := v.received.insert source n }

def install (i source endTick : Nat) : Run Unit := do
  let g ← game i
  unless g.count source == endTick && !g.ends.contains source do throw (IO.userError "invalid end")
  observe s!"drain:{i}" s!"facts:L{source}/{endTick},"
  update i fun v => { v with ends := v.ends.insert source endTick }

def send (i : Nat) (deliver : List Nat) (hold : List Nat := []) : Run Unit := do
  let routes := (deliver.map fun j => s!":>{j}") ++ (hold.map fun j => s!":+{j}")
  act (s!"send:{i}" ++ String.join routes)
  for j in deliver do accept j i (← game i).applied

def transfer (i j : Nat) (header : String) : Run Unit := do
  observe s!"take:{i}:{j}" header
  act s!"receive:{i}:{j}"

def reportChecksum (i tick : Nat) : Run Unit := do
  let g ← game i
  let some value := g.results[tick]? | throw (IO.userError "no executed result")
  unless tick ≤ g.finalReports do throw (IO.userError "speculative result")
  transfer i 0 s!"checksum:{tick}:{value}"

def empty (i j : Nat) := act s!"empty:{i}:{j}"

def lost (i : Nat) : Run Unit := do
  act s!"lost:0:{i}"
  events 0 s!"Lost{i},"
  observe s!"stats:0:{i}" "closed"

structure Exchange where
  source : Nat
  guest : Nat
  hostCount : Nat
  guestCount : Nat

/-- The host advertises its count when the route closed, even if another
    donor uploads before this Stop reaches the guest. -/
def notify (source guest hostCount : Nat) (reason := "Lost") (early := false) : Run Exchange := do
  let tag := if reason == "Lost" then 2 else if reason == "Kicked" then 1 else 0
  transfer 0 guest s!"stop:{source}:{hostCount}:{tag}:{early}"
  events guest s!"{reason}{source},"
  observe s!"stats:{guest}:{source}" "closed"
  let count := (← game guest).count source
  if early && count == hostCount then install guest source hostCount
  else observe s!"drain:{guest}" "facts:"
  return ⟨source, guest, hostCount, count⟩

def data (i j source k : Nat) : Run Unit := do
  transfer i j s!"data:{source}:{k}"
  let count := (← game j).count source
  if k > count then throw (IO.userError "gap in repair")
  accept j source (max count (k+1))

def Exchange.upload (x : Exchange) : Run Unit := do
  for k in [x.hostCount:x.guestCount] do data x.guest 0 x.source k

def Exchange.report (x : Exchange) : Run Unit := do
  unless (← game 0).count x.source ≥ x.guestCount do throw (IO.userError "premature report")
  transfer x.guest 0 s!"report:{x.source}:{x.guestCount}"

def commit (i source e : Nat) : Run Unit := do
  if let some previous := (← game i).ends[source]? then
    unless previous == e do throw (IO.userError "changed a published end")
    observe s!"drain:{i}" "facts:"
  else install i source e

def decide (source : Nat) : Run Unit := do
  commit 0 source ((← game 0).count source)

def Exchange.download (x : Exchange) : Run Unit := do
  let e := (← game 0).ends[x.source]!
  for k in [x.guestCount:e] do data 0 x.guest x.source k
  transfer 0 x.guest s!"commit:{x.source}:{e}"
  commit x.guest x.source e

end Trace
