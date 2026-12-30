import Trace

/- Generate concrete worker and transport schedules. Every sample belongs to
   one immutable incarnation. Rebuild the game from the visible prefixes at
   each request, independently of packet grouping or incremental invalidation.
   A command is always on the left of the trace separator. The right side
   includes both speculative work and completed, irreversible frames. -/
namespace JoinTrace

structure Stream where
  id : Nat
  serial : Nat
  marker : Option Nat := none
  j : Nat := 0
  first : Nat := 0
  -- Absolute indexing. The zeroes below first are never wire records.
  values : Array Nat := #[]
  applied : Nat := 0
  closed : Option Nat := none
  deriving Inhabited, Repr

def Stream.key (s : Stream) := s!"{s.id}.{s.serial}"

def Stream.period (s : Stream) := s!"{s.key}:{(s.marker.map toString).getD "-"}:{s.j}:{s.first}"

def Stream.basis (s : Stream) (seed : Nat) :=
  if seed ≤ s.first then "-" else toString s.values[seed-1]!

structure Offer where
  id : Nat
  serial : Nat
  seed : Nat
  lead : Nat
  pad : Nat
  lag : Nat
  deriving Inhabited, Repr

def Offer.key (o : Offer) := s!"{o.id}.{o.serial}"

structure Slice where
  serial : Nat
  seen : Nat
  ended : Bool := false
  deriving Inhabited, Repr

structure Game where
  localKey : Nat
  prediction : Nat
  seed : Nat := 0
  history : Option Nat := none
  slices : List Slice := []
  slot : Option (Offer × Nat) := none
  -- Facts are received between decisions. 'rendered' also remembers the
  -- private marker, so identical buttons can still force correction.
  rendered : List (String × Option Nat) := []
  completed : Nat := 0
  published : Nat := 0
  sampled : Nat := 0
  latched : Bool := false
  delay : Nat := 0
  restored : Bool := false
  deriving Inhabited

def Game.tip (g : Game) := g.seed + g.rendered.length

def Game.known (g : Game) :=
  (((g.slices.filter (!·.ended)).map Slice.seen) ++ g.history.toList).min?.getD g.tip

def Game.see (g : Game) (serial n : Nat) : Game :=
  {g with slices := ⟨serial,n,false⟩ :: g.slices.filter (·.serial != serial)}

structure World where
  script : Trace.Script
  streams : List Stream
  games : Std.HashMap Nat Game
  ids : List Nat
  nextSerial : Nat
  checks : Nat
  deriving Inhabited

def World.byKey (w : World) (key : Nat) := (w.streams.find? (·.serial == key)).get!

def World.localStream (w : World) (id : Nat) :=
  w.streams.find? (·.serial == w.games[id]!.localKey)

def World.source (w : World) (id : Nat) := (w.localStream id).get!

def World.marker (w : World) (tick : Nat) := w.streams.find? (·.marker == some tick)

def World.frame (w : World) (g : Game) (tick : Nat) : String × Option Nat := Id.run do
  let mut inputs := ""
  let mut changes := ""
  let mut marker := none
  for stream in w.streams.mergeSort (fun a b => a.id ≤ b.id) do
    let some slice := g.slices.find? (·.serial == stream.serial) | continue
    if stream.marker == some tick then marker := some stream.serial
    if slice.ended && stream.marker.isSome && slice.seen == stream.j then continue
    if slice.ended && slice.seen == tick then changes := changes ++ s!"L{stream.id},"
    if tick < stream.j || (slice.ended && slice.seen ≤ tick) then continue
    if stream.marker.isSome && tick == stream.j then changes := changes ++ s!"J{stream.id},"
    let value := if tick < slice.seen then stream.values[tick]! else 0
    inputs := inputs ++ s!"{stream.id}={value},"
  let checksum := w.checks > 0 && (tick+1)%w.checks == 0
  return (inputs ++ changes ++ (if checksum then "#;" else ";"),marker)

abbrev Run := StateT World IO

def require (condition : Bool) (message : String) : Run Unit := do
  unless condition do throw (IO.userError message)

def run (out : IO.FS.Handle) (label : String) (ids : List Nat) (play : Run Unit)
    (checks := 0) (ticks := 1024) (prediction := 8) (bytes := 1200) : IO Unit := do
  let streams := ids.zipIdx.map fun (i,n) => ({id := i, serial := n+1} : Stream)
  let slices := streams.map fun s => ({serial := s.serial, seen := 0} : Slice)
  let games := Std.HashMap.ofList (streams.map fun s => (s.id,({localKey := s.serial, slices, prediction} : Game)))
  let setup := Trace.start ids (fun _ => prediction) bytes checks
  let script := {setup with commands := setup.commands ++ s!"!{ticks}"}
  let (_,w) ← play.run {script,streams,games,ids,checks,nextSerial := ids.length+1}
  w.script.write out ("+" ++ label)

def act (action : String) : Run Unit := modify fun w => {w with script := w.script.doStep action}

def observe (action value : String) : Run Unit := modify fun w => {w with script := w.script.read action value}

def game (id : Nat) : Run Game := return (← get).games[id]!

def change (id : Nat) (f : Game → Game) : Run Unit :=
  modify fun w => {w with games := w.games.insert id (f w.games[id]!)}

def replace (s : Stream) : Run Unit := modify fun w =>
  {w with streams := s :: w.streams.filter (·.serial != s.serial)}

def source (id : Nat) : Run Stream := return (← get).source id

def events (i : Nat) (value := "") := observe s!"events:{i}" ("events:" ++ value)

def route (a b : Nat) (value : String) := observe s!"route:{a}:{b}" value

def transfer (a b : Nat) (header : String) : Run Unit := do
  observe s!"take:{a}:{b}" header
  act s!"receive:{a}:{b}"

def drain (i : Nat) (facts := "") := observe s!"drain:{i}" ("facts:" ++ facts)

def apply (i : Nat) : Run Unit := do
  act s!"apply:{i}"
  if let some s := (← get).localStream i then replace {s with applied := s.values.size}

def status (i : Nat) : Run Unit := do
  let w ← get
  let g := w.games[i]!
  let start := (w.localStream i).map Stream.j
  observe s!"status:{i}" s!"{g.tip}:{(start.map toString).getD "-"}:{start.all (g.tip < ·)}:{g.delay}"

def inspect (i : Nat) (pending : Option Nat) : Run Unit := do
  let w ← get
  let g := w.games[i]!
  let waits := (w.ids.mergeSort (· ≤ ·)).filter fun id => g.slices.any fun v =>
    v.serial != g.localKey && !v.ended && (w.byKey v.serial).id == id && g.tip ≥ v.seen + g.prediction
  let frames := g.rendered.map Prod.fst
  observe s!"view:{i}" (Trace.view g.sampled g.known (min g.known g.tip) pending g.completed waits
    frames (frames.take (g.published-g.seed)))
  status i

def delay (i n : Nat) : Run Unit := do
  act s!"delay:{i}:{n}"
  change i fun g => {g with delay := n}

def issue (i button : Nat) (handoff := true) : Run Unit := do
  let g ← game i
  let self := (← get).localStream i
  let fresh := !g.latched && self.any (·.j ≤ g.tip)
  observe s!"ask:{i}:{button}" (toString fresh.toNat)
  if fresh then
    let s := self.get!
    let start := s.values.size
    require (start ≤ g.tip+g.delay) "unexpected retarget"
    let pad := if s.first == start then 0 else 7
    let values := (s.values ++ Array.replicate (g.tip+g.delay-start) pad).push button
    replace {s with values}
    change i fun v => {(v.see s.serial values.size) with sampled := v.sampled+1, latched := true, slot := none}
    if let some (o,latest) := g.slot then
      if start ≤ latest then
        let j := start+o.lead
        let first := j+o.pad
        replace {id := o.id,serial := o.serial,marker := some start,j,first,values := Array.replicate first 0}
        change i (·.see o.serial first)
  if handoff then apply i
  let w ← get
  let v := w.games[i]!
  let budget := if v.history.isSome || (w.localStream i).isNone then 0 else v.prediction
  let advance := decide (g.tip < v.known + budget)
  let frames := (List.range' g.seed (g.rendered.length+advance.toNat)).map (w.frame v)
  let common := ((frames.zip g.rendered).takeWhile fun (a,b) => a == b).length
  require (g.seed+common ≥ g.published && v.known ≥ g.published) "confirmed history revised"
  change i fun u => {u with rendered := frames, latched := !advance && u.latched}
  inspect i (if common < frames.length then some (g.seed+common) else none)

def finish (i : Nat) (sum := 0) (handoff := true) : Run Unit := do
  let g ← game i
  let published := min g.tip g.known
  let progress := g.restored || g.completed != g.tip || g.published != published
  observe s!"finish:{i}:{sum}" (toString progress.toNat)
  if handoff then apply i
  change i fun v => {v with completed := g.tip, published, restored := false}
  inspect i none
  events i

def advance (i button : Nat) (sum := 0) (handoff := true) : Run Unit := do
  issue i button handoff
  finish i sum handoff

-- Publish the indicated consecutive run. Markers travel with it, even when
-- the receiver has not yet seen any reliable commitment message.
def inputs (i : Nat) (s : Stream) (start stop : Nat) : Run String := do
  let w ← get
  let g ← game i
  let some v := g.slices.find? (·.serial == s.serial) | throw (IO.userError "unknown stream")
  require (!v.ended && v.seen == start && start < stop && stop ≤ s.applied) s!"gap {s.key} {start}..{stop}"
  change i (·.see s.serial stop)
  let mut facts := String.join ((List.range' start (stop-start)).map fun t => s!"{s.id}/{t}={s.values[t]!},")
  if s.id == 0 then
    for tick in [start:stop] do
      if let some p := w.marker tick then
        change i fun v => {(v.see p.serial p.first) with
          delay := if p.serial == v.localKey then max v.delay (p.first-p.j) else v.delay}
        facts := facts ++ s!"M{p.id}/{tick}/{p.j}/{p.first},"
  return facts

def closed (i : Nat) (s : Stream) (endTick : Nat) : Run String := do
  let g ← game i
  require (g.slices.any fun v => v.serial == s.serial && !v.ended && v.seen == endTick) "end before repair"
  change i fun v => {v with slices := v.slices.map fun r => if r.serial == s.serial then {r with ended := true} else r}
  return s!"L{s.id}/{endTick},"

def prepare (id lead pad : Nat) (lag := 20) (prediction := 8) : Run Offer := do
  let w ← get
  let seed := w.games[0]!.published
  let o : Offer := ⟨id,w.nextSerial,seed,lead,pad,lag⟩
  observe s!"prepare:0:{id}:{lead}:{pad}:{lag}" s!"seed:{seed}"
  act s!"join:{id}:{prediction}"
  modify fun t => {t with nextSerial := t.nextSerial+1, ids := id :: t.ids.erase id}
  route 0 id "Preparing"
  route id 0 "Preparing"
  observe s!"link:0:{id}" "none"
  return o

def seed (o : Offer) : Run Unit := do
  transfer 0 o.id s!"begin:{o.key}:{o.seed}:{o.lead}:{o.pad}:{o.lag}"
  let periods := (← get).streams.filter fun s => s.marker.all (· < o.seed) && s.closed.all (· ≥ o.seed)
  for s in periods.mergeSort (fun a b => a.id ≤ b.id) do
    transfer 0 o.id s!"basis:{s.period}:true:{s.basis o.seed}"
  transfer 0 o.id "seeded"
  observe s!"snapshot:{o.id}" (toString o.seed)

def restore (o : Offer) (prediction := 8) : Run Unit := do
  observe s!"restore:{o.id}:{o.seed}" "true"
  let periods := (← get).streams.filter fun s => s.marker.all (· < o.seed) && s.closed.all (· ≥ o.seed)
  let slices := periods.map fun s => ({serial := s.serial,seen := max o.seed s.first} : Slice)
  let g : Game := {
    localKey := o.serial, prediction,seed := o.seed,history := some o.seed
    slices,completed := o.seed,published := o.seed,delay := o.pad,restored := true}
  modify fun w => {w with games := w.games.insert o.id g}
  observe s!"snapshot:{o.id}" "-"
  status o.id

def replayed (o : Offer) : Run Unit := do
  let n := (← game o.id).completed
  transfer o.id 0 s!"replayed:{n}"
  observe s!"replayed:0:{o.id}" (toString n)

def restored (o : Offer) (prediction := 8) : Run Unit := do
  seed o
  restore o prediction
  advance o.id 99
  replayed o

def drainSlot (o : Offer) (c : Nat) : Run Unit := do
  let latest := c+255-o.lead-o.pad
  require ((← source 0).applied ≤ latest && (← game 0).slot.isNone) "unavailable slot"
  drain 0 s!"A{o.id}/{latest},"
  change 0 fun g => {g with slot := some (o,latest)}

def admit (o : Offer) (c : Nat) : Run Unit := do
  drainSlot o c
  route 0 o.id "Committed"
  observe s!"cancel:0:{o.id}" "false"

def live (i : Nat) : Run Unit := change i fun g => {g with history := none}

-- Original stream identity is independent of the physical sender. In
-- particular Alice can pack her run and Bob's in the same trial datagram.
def records (s : Stream) (start stop : Nat) : Run String := do
  let w ← get
  require (start < stop && stop ≤ s.applied && start ≥ s.first) "empty send"
  let mut frames := ""
  for tick in [start:stop] do
    if s.id == 0 then
      if let some p := w.marker tick then frames := frames ++ s!"M{p.key}/{p.j-tick}/{p.first-p.j}"
    frames := frames ++ "."
  return frames

def send (i : Nat) (s : Stream) (generation start stop ack : Nat) (round := 0) : Run Unit := do
  let frames ← records s start stop
  let header := if round == 0 then s!"i{s.serial}/{start}/{ack}/" else s!"t{round}/{s.serial}/{start}/"
  require ((s.id == 0 || i == 0) && (round == 0 || s.id == 0)) "not a primary hop"
  observe s!"udp:{s.id}" s!"{i}:{generation}:{header}{frames}"

def shortcut (i j : Nat) (allowed := true) := observe s!"shortcut:{i}:{j}:true" (toString allowed)

def copy (i : Nat) (s : Stream) (generation : Nat) : Run Unit := do
  let start := max s.first (s.applied-2)
  let frames ← records s start s.applied
  observe s!"udp:{s.id}" s!"{i}:{generation}:c{s.serial}/{start}/{frames}"

def deliver (i j : Nat) (contact := true) := observe s!"deliver:{i}:{j}" (toString contact)

def ack (i j generation n : Nat) (round := 0) : Run Unit := do
  require (i == 0 || j == 0) "no peer receipt hop"
  let serial := (← source j).serial
  let tag := if round == 0 then "a" else s!"r{round}/"
  observe s!"udp:{i}" s!"{j}:{generation}:{tag}{serial}/{n}"
  deliver i j

end JoinTrace
