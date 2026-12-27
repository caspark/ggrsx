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
    (frozen : Bool) (issued committed : List String) :=
  let restore := (pending.map toString).getD "-"
  s!"{sampled}:{known}:{confirmed}:{restore}:{completed}:{frozen.toNat}:{String.join issued}:{String.join committed}"

/- The directed games use more than three streams and different buttons.
   Keep every actual input at its sender. A recipient knows only a prefix
   of each stream. Rebuild the whole game on each request and compare it
   with the last issued history to find the first correction. -/
/-- Release depends on receipt by the authority, not just local readiness.
    A busy writer keeps an ordered list of votes in its session. Transport
    owns the next FIFO, independently of preparation on the reverse link. -/
structure Ballots where
  queued : List Nat := []
  inFlight : List Nat := []
  arrived : List Nat := []

structure Instruction where
  target : Nat
  voluntary : Bool
  slot : Nat
  deriving Inhabited

def Instruction.stop (p : Instruction) := p.slot + 2

def Instruction.notice (p : Instruction) :=
  (if p.voluntary then "Left" else "Kicked") ++ s!"{p.target},"

structure Game where
  inputs : Array Nat := #[]
  sampled : Nat := 0
  delay : Nat := 0
  received : Std.HashMap Nat Nat := {}
  stops : Std.HashMap Nat Nat := {}
  history : List String := []
  confirmed : Nat := 0
  prepared : List Nat := []
  disconnected : List Nat := []
  ended : Bool := false
  fresh : Bool := false
  round : Nat := 0
  votes : Ballots := {}
  releases : List Instruction := []
  notices : String := ""
  deriving Inhabited

def Game.frozen (g : Game) := !g.prepared.isEmpty

def Game.count (g : Game) (id : Nat) := g.received.getD id 0

def Game.known (g : Game) (ids : List Nat) :=
  let active := ids.filter fun i => g.stops[i]?.all (g.count i < ·)
  ((active.map g.count).min?).getD g.history.length

structure World where
  script : Script
  ids : List Nat
  prediction : Nat
  checks : Bool
  games : Std.HashMap Nat Game := {}
  pending : List (Nat × Bool) := []
  instructions : List Instruction := []
  removed : List Nat := []
  held : Std.HashMap (Nat × Nat) Nat := {}
  losses : List Nat := []

def World.game (w : World) (i : Nat) := w.games.getD i {}

def World.frame (w : World) (g : Game) (tick : Nat) : String := Id.run do
  let mut inputs := ""
  let mut changes := ""
  for i in w.ids do
    if g.stops[i]? == some tick then changes := changes ++ s!"L{i},"
    if g.stops[i]?.all (tick < ·) then
      let value := if tick < g.count i then (w.game i).inputs[tick]! else 0
      inputs := inputs ++ s!"{i}={value},"
  return inputs ++ changes ++ (if w.checks then "#;" else ";")

abbrev Run := StateT World IO

def run (out : IO.FS.Handle) (label : String) (ids : List Nat) (play : Run Unit)
    (prediction := 8) (bytes := 1200) (checks := false) : IO Unit := do
  let script := start ids (fun _ => prediction) bytes checks.toNat
  let (_, final) ← play.run { script, ids, prediction, checks }
  final.script.write out label

def act (cmd : String) : Run Unit := modify fun w => { w with script := w.script.doStep cmd }

def observe (cmd value : String) : Run Unit :=
  modify fun w => { w with script := w.script.read cmd value }

def game (i : Nat) : Run Game := return (← get).game i

def update (i : Nat) (f : Game → Game) : Run Unit :=
  modify fun w => { w with games := w.games.insert i (f (w.game i)) }

def inspect (i : Nat) (pending : Option Nat := none) (previous : Option Game := none) : Run Unit := do
  let g ← game i
  let done := previous.getD g
  observe s!"view:{i}" (view g.sampled (g.known (← get).ids) g.confirmed pending
    done.history.length g.frozen g.history (done.history.take done.confirmed))

def events (i : Nat) : Run Unit := do
  observe s!"events:{i}" ("events:" ++ (← game i).notices)
  update i fun g => { g with notices := "" }

def takeMessage (sender recipient : Nat) (kind : String) : Run Unit := do
  if (← game sender).ended || (← game recipient).ended then
    throw (IO.userError "control link closed")
  observe s!"take:{sender}:{recipient}" kind

def deliverMessage (sender recipient : Nat) (kind : String) : Run Unit := do
  takeMessage sender recipient kind
  act s!"receive:{sender}:{recipient}"

def empty (sender recipient : Nat) := act s!"empty:{sender}:{recipient}"

/-- The leaver counts until its own release. Only the oldest outstanding
    instruction is eligible, even if all votes for a later one arrived. -/
def releaseNext : Run Bool := do
  if (← game 0).frozen then return false
  for p in (← get).instructions do
    let w ← get
    if w.removed.contains p.target then continue
    let attached := w.ids.filter fun i => !w.removed.contains i
    unless attached.all (fun i => (w.game i).votes.arrived.contains p.target) do return false
    for i in attached do
      if i == 0 then update i fun g => { g with notices := g.notices ++ p.notice }
      else update i fun g => { g with releases := g.releases ++ [p] }
    modify fun world => { world with removed := p.target :: world.removed }
    return true
  return false

/-- Check local readiness whenever a prefix or a recovery boundary changes.
    The authority's own vote needs no transport. -/
def checkReady (i : Nat) : Run Unit := do
  let w ← get
  if (w.game i).frozen || (w.game i).ended then return
  for target in w.ids do
    let g ← game i
    if w.removed.contains target then continue
    let some p := w.instructions.find? (·.target == target) | continue
    if g.count 0 ≤ p.slot || g.count target < p.stop then continue
    let votes := g.votes
    if (votes.queued ++ votes.inFlight ++ votes.arrived).contains target then continue
    let next := if i == 0 then { votes with arrived := votes.arrived ++ [target] }
                else { votes with queued := votes.queued ++ [target] }
    update i fun v => { v with votes := next }

def popVote (i : Nat) : Run Unit := do
  let v := (← game i).votes
  let target :: rest := v.queued | throw (IO.userError s!"missing vote from {i}")
  takeMessage i 0 s!"vote:{target}"
  update i fun g => { g with votes := { v with queued := rest, inFlight := v.inFlight ++ [target] } }

def receiveVote (i : Nat) : Run Unit := do
  let v := (← game i).votes
  let target :: rest := v.inFlight | throw (IO.userError "vote not in transport")
  act s!"receive:{i}:0"
  update i fun g => { g with votes := { v with inFlight := rest, arrived := v.arrived ++ [target] } }

def vote (i : Nat) : Run Unit := do
  popVote i
  receiveVote i

def release (i : Nat) : Run Unit := do
  let g ← game i
  let p :: rest := g.releases | throw (IO.userError s!"no permission to release at {i}")
  if g.ended || g.frozen then throw (IO.userError "release on closed or frozen link")
  deliverMessage 0 i s!"release:{p.target}"
  update i fun v => { v with releases := rest, ended := p.target == i, notices := v.notices ++ p.notice }

/-- Knowledge of the authority stream includes its instructions. A late
    instruction can never undo an earlier recovery cutoff. -/
def accept (i source n : Nat) : Run Unit := do
  unless n ≤ (← game source).inputs.size do throw (IO.userError "nonexistent input")
  let g ← game i
  if n < g.count source then throw (IO.userError "receipt regressed")
  let mut stops := g.stops
  if source == 0 then
    for p in (← get).instructions do
      -- Accept even a cancelled instruction's input. Only a newly learned
      -- stop for this recipient's prepared target must wait for commitment.
      if g.count source ≤ p.slot && p.slot < n && !g.prepared.contains p.target then
        stops := stops.insert p.target (min (stops.getD p.target p.stop) p.stop)
  update i fun v => { v with received := v.received.insert source n, stops }
  checkReady i

/-- The attempted sample is supplied even on a retry or a frozen tick.
    Only the model's scheduling rules decide whether to consume it. -/
def advance (i value : Nat) (capacity : Option Nat := none) : Run Unit := do
  act s!"ask:{i}:{value}"
  let old ← game i
  if old.ended || old.frozen then
    inspect i
    return

  let tip := old.history.length
  let assigned := tip + old.delay
  let left := old.stops[i]?.any (· ≤ old.inputs.size)
  if !left && old.inputs.size ≤ assigned && capacity.all (assigned < ·) then
    let pad := if old.inputs.isEmpty then 0 else 7
    let inputs := (old.inputs ++ Array.replicate (assigned - old.inputs.size) pad).push value
    if i == 0 then
      for slot in [old.inputs.size:inputs.size] do
        let (target, voluntary) :: pending := (← get).pending | break
        let plan : Instruction := { target, voluntary, slot }
        modify fun w => { w with pending, instructions := w.instructions ++ [plan] }
    update i fun g => { g with inputs, sampled := g.sampled + 1, fresh := true }
    accept i i inputs.size

  let g ← game i
  let w ← get
  let known := g.known w.ids
  let ready := left || assigned < g.inputs.size
  let stop := if ready && tip < known + w.prediction then tip + 1 else tip
  let history := (List.range stop).map (w.frame g)
  let start := ((old.history.zip history).takeWhile (fun (x, y) => x == y)).length
  let confirmed := min known stop
  unless old.confirmed ≤ start && old.confirmed ≤ confirmed do
    throw (IO.userError "changed confirmed history")
  update i fun v => { v with history, confirmed }
  inspect i (if start < stop then some start else none) (some old)
  if start < stop then act s!"finish:{i}:{i}"

/-- Prepare closes the gameplay route at this recipient. A packet already
    in flight can still arrive, but only reliable repair can add records. -/
def datagram (sender recipient n : Nat) : Run Unit := do
  let g ← game recipient
  if g.prepared.contains sender || g.disconnected.contains sender then return
  accept recipient sender (max n (g.count sender))

/-- Each call drains one burst. A gap delivers only the suffix, leaving
    the recipient's contiguous prefix unchanged. -/
def send (i : Nat) (deliver hold gap : List Nat := []) : Run Unit := do
  let sender ← game i
  let mut cmd := s!"send:{i}"
  for j in deliver ++ hold ++ gap do
    if (← game j).ended then continue
    if gap.contains j then cmd := cmd ++ s!":~{j}"
    else if hold.contains j then
      cmd := cmd ++ (if sender.fresh then s!":+{j}" else s!":*{j}")
      if sender.fresh then
        modify fun w => { w with held := w.held.insert (i, j) sender.inputs.size }
    else if sender.fresh then
      cmd := cmd ++ s!":>{j}"
      datagram i j sender.inputs.size
    else cmd := cmd ++ s!":?{j}"
  act cmd
  update i fun g => { g with fresh := false }

def broadcast (i : Nat) (drop hold : List Nat := []) : Run Unit := do
  send i ((← get).ids.filter fun j => i != j && !drop.contains j && !hold.contains j) hold

def drain (sender recipient : Nat) : Run Unit := do
  act s!"drain:{sender}:{recipient}"
  let some n := (← get).held[(sender, recipient)]? | throw (IO.userError "no held inputs")
  modify fun w => { w with held := w.held.erase (sender, recipient) }
  datagram sender recipient n

def lose (i : Nat) : Run Unit := do
  act s!"lost:0:{i}"
  update i fun g => { g with ended := true }
  modify fun w => { w with losses := w.losses ++ [i], pending := w.pending.filter (·.1 != i) }
  update 0 fun g => { g with prepared := i :: g.prepared, round := g.round + 1 }
  inspect 0

def prepare (i lost : Nat) : Run Unit := do
  let round := (← get).losses.idxOf lost
  unless round == (← game i).round && round < (← get).losses.length do throw (IO.userError "unexpected round")
  let scheduled := ((← game 0).stops[lost]?.map toString).getD "-"
  deliverMessage 0 i s!"prepare:{round+1}:{lost}:{scheduled}"
  update i fun g => { g with prepared := lost :: g.prepared, round := g.round + 1 }
  inspect i

def freeze (ids : List Nat) : Run Unit := do
  for i in ids do
    unless (← game i).frozen do throw (IO.userError "missing preparation")
    advance i 0

def install (i : Nat) (decisions : List (Nat × Nat)) : Run Unit := do
  for (source, stop) in decisions do
    unless (← game i).count source ≥ stop do throw (IO.userError "missing repair")
    unless (← game i).prepared.contains source do throw (IO.userError "stream not prepared")
    if i == 0 then modify fun w => { w with removed := source :: w.removed }
    update i fun g => { g with
      stops := g.stops.insert source stop, prepared := g.prepared.erase source,
      disconnected := source :: g.disconnected, notices := g.notices ++ s!"lost{source}," }
  checkReady i
  inspect i

def repair (sender recipient source : Nat) : Run Unit := do
  let n := (← game recipient).count source + 1
  unless n ≤ (← game sender).count source do throw (IO.userError "invalid donor")
  deliverMessage sender recipient s!"data:{(← game recipient).round}:{source}:{n-1}"
  accept recipient source n

/-- A receipt alone is not a report. The graph advances on the last
    (Frozen) frame; check every preceding receipt on that same link. -/
def report (i : Nat) (sources : List Nat) : Run Unit := do
  let g ← game i
  unless g.frozen do throw (IO.userError "report before preparation")
  for source in sources do
    deliverMessage i 0 s!"receipt:{g.round}:{source}:{g.count source}"
  deliverMessage i 0 s!"frozen:{g.round}:{g.confirmed}"

def commitMessage (i stop : Nat) (localEnd : Option Nat := none) : Run Unit := do
  let limit := (localEnd.map toString).getD "-"
  deliverMessage 0 i s!"commit:{(← game i).round}:{stop}:{limit}"

def fetch (donor source stop : Nat) : Run Unit := do
  let host ← game 0
  unless host.count source < stop && (← game donor).count source ≥ stop do
    throw (IO.userError "donor lacks complete suffix")
  deliverMessage 0 donor s!"fetch:{host.round}:{source}:{host.count source}:{stop}"

end Trace
