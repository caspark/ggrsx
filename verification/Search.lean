import Directed
import Departure
import Model
import Trace
import Split

/- The two survivors can run workers independently. Network counts include
   facts still in the inbox. A worker incorporates that inbox only on ask. -/
structure Node where
  worker : View := {}
  peer : Nat := 0
  third : Nat := 0
  installed : Bool := false
  deriving Inhabited, BEq, Hashable

def Node.refresh (n : Node) : View :=
  let v := { n.worker with peer := n.peer, third := n.third }
  if n.installed then v.install n.third else v

inductive Message where
  | stop (count : Nat) | data (tick : Nat) | report (count : Nat) | commit (count : Nat)
  deriving BEq, Hashable, Inhabited

def Message.header : Message → String
  | .stop n => s!"stop:2:{n}:2:false"
  | .data n => s!"data:2:{n}"
  | .report n => s!"report:2:{n}"
  | .commit n => s!"commit:2:{n}"

structure Pair where
  a : Node := {}
  b : Node := {}
  hostSeal : Option Nat := none
  guestSeal : Option Nat := none
  toA : List Message := []
  toB : List Message := []
  stopped : Bool := false
  deriving BEq, Hashable, Inhabited

namespace Pair

def actions (p : Pair) (limit : Nat) : List (Char × Pair) := Id.run do
  if p.stopped then return []
  let mut result := []
  for guest in [false, true] do
    let (n, peer, closed) := if guest then (p.b, p.a, p.guestSeal) else (p.a, p.b, p.hostSeal)
    let localStep (code : Char) (t : Node) :=
      if guest then (code.toUpper, { p with b := t }) else (code, { p with a := t })
    if n.worker.pending.isSome then
      result := localStep 'f' { n with worker := n.worker.step .finish } :: result
    else if n.worker.tip < limit then
      result := localStep 'a' { n with worker := n.refresh.issue } :: result
    if n.peer < peer.worker.sampled then
      result := localStep 'p' { n with peer := peer.worker.sampled } :: result
    if n.third < limit then
      let t := if closed.isSome then n else { n with third := n.third+1 }
      result := localStep 'c' t :: result

  if p.hostSeal.isNone then
    result := ('d', { p with hostSeal := some p.a.third, toB := [.stop p.a.third] }) :: result
  if let msg :: tail := p.toA then
    let next := { p with toA := tail }
    let delivered := match msg with
      | .data tick => { next with a.third := tick + 1 }
      | .report n => { next with a.installed := true, toB := (List.range' n (p.a.third - n)).map .data ++ [.commit p.a.third] }
      | _ => panic! "invalid message for A"
    result := ('r', delivered) :: result
  if let msg :: tail := p.toB then
    let next := { p with toB := tail }
    let delivered := match msg with
      | .stop h => { next with guestSeal := some p.b.third, toA := (List.range' h (p.b.third - h)).map .data ++ [.report p.b.third] }
      | .data tick => { next with b.third := tick + 1 }
      | .commit n => if p.b.third == n then { next with b.installed := true } else panic! "gap"
      | _ => panic! "invalid message for B"
    result := ('R', delivered) :: result
  return ('X', { p with stopped := true }) :: result

end Pair

/-- Validate the button history without calling the frame constructor used
    to issue it. A missing client and a guessed zero are different outcomes. -/
def actualAt (v : View) (n : Nat) : Bool :=
  let f := v.history[n]?.getD default
  f.peer && n < v.peer &&
    if v.cutoff.any (· ≤ n) then f.third.isNone && f.left == (v.cutoff == some n)
    else n < v.third && f.third == some (2*n+1) && !f.left

def legal (old v : View) : Bool :=
  let immutable := v.history.take old.confirmed == old.history.take old.confirmed &&
    v.confirmed ≥ old.confirmed && v.tip ≤ v.confirmed + v.prediction
  let committed := v.history.take v.committed.length == v.committed &&
    v.committed.take old.committed.length == old.committed
  let retained := match v.pending with
    | some start => start ≥ old.committed.length && start ≥ v.completed - v.prediction && start ≤ v.completed &&
        v.completed == old.completed && v.committed == old.committed
    | none => v.completed == v.tip && v.committed.length == v.confirmed
  immutable && committed && retained && (List.range v.confirmed).all (actualAt v)

def validEdge (old p : Pair) (code : Char) : Bool := Id.run do
  for (before, after, ask) in [(old.a, p.a, 'a'), (old.b, p.b, 'A')] do
    let v := after.worker
    if v.failed.isSome || !legal before.worker v || before.third > after.third then return false
    if v.third > after.third || v.peer > after.peer || v.cutoff.any (· != after.third) then return false
    if before.installed && (!after.installed || before.third != after.third) then return false
    if code == ask then
      match v.pending with
      | none => if before.worker.history != v.history then return false
      | some start =>
        if start ≥ v.tip || before.worker.history.take start != v.history.take start ||
            before.worker.history[start]? == v.history[start]? then return false
  if p.a.installed then
    if p.hostSeal.isNone || p.guestSeal.isNone || p.a.third != max p.hostSeal.get! p.guestSeal.get! then return false
  if p.b.installed && (!p.a.installed || p.a.third != p.b.third) then return false
  let common := min p.a.worker.confirmed p.b.worker.confirmed
  return p.a.worker.history.take common == p.b.worker.history.take common

def setup (depth : Nat) (num : Nat) : Trace.Script := Id.run do
  let initial := Trace.start [0,1,2] fun i => if i == 2 then 8 else depth
  -- C's one-way shortcut leaves A and B free to receive independent
  -- prefixes. The ordinary send following A's receipt drops its relays.
  let mut s := initial.read "shortcut:2:1:true" "true"
  for tick in [:num] do
    s := ((s.read s!"ask:2:{2*tick+1}" "1").read "finish:2:0" "1").doStep "apply:2 send:2:+0:+1"
  return s

def showView (v : View) (guest : Bool) :=
  let encode (f : Frame) :=
    let (a, b) := if guest then (f.peer.toNat, 1) else (1, f.peer.toNat)
    let c := (f.third.map fun n => s!"2={n},").getD ""
    let change := if f.left then "L2," else ""
    s!"0={a},1={b},{c}{change};"
  let peer := if v.tip ≥ v.peer + v.prediction then [1 - guest.toNat] else []
  let waits := if v.cutoff.isNone && v.tip ≥ v.third + v.prediction then peer ++ [2] else peer
  Trace.view v.sampled v.known v.confirmed v.pending v.completed waits
    (v.history.map encode) (v.committed.map encode)

def inspect (s : Trace.Script) (p : Pair) :=
  (s.read "view:0" (showView p.a.worker false)).read "view:1" (showView p.b.worker true)

def play (s : Trace.Script) (old p : Pair) (code : Char) : Trace.Script := Id.run do
  let i := code.isUpper.toNat
  let j := 1 - i
  let (before, after) := if i == 1 then (old.b, p.b) else (old.a, p.a)
  let sampled := before.worker.sampled != after.worker.sampled
  let op := code.toLower
  let mut script := s
  match op with
  | 'a' =>
    script := (script.read s!"ask:{i}:1" (toString sampled.toNat)).doStep s!"apply:{i}"
    if after.worker.pending.isNone then script := script.read s!"finish:{i}:0" "0"
  | 'f' =>
    let moved := after.worker.completed != before.worker.completed
    script := (script.read s!"finish:{i}:0" (toString moved.toNat)).doStep s!"apply:{i}"
  | 'p' => script := script.doStep s!"packet:{j}:{i}"
  | 'c' => script := script.doStep s!"packet:2:{i}"
  | 'd' => script := script.doStep "lost:0:2"
  | 'x' => script := script.doStep "lost:1:0"
  | 'r' =>
    let m := if i == 1 then old.toB.head! else old.toA.head!
    script := (script.read s!"take:{j}:{i}" m.header).doStep s!"receive:{j}:{i}"
  | _ => panic! "invalid action"
  let stopped := old.hostSeal != p.hostSeal || old.guestSeal != p.guestSeal
  let event := if p.stopped then "failed," else if stopped then "Lost2," else ""
  script := script.read s!"events:{i}" ("events:" ++ event)
  if p.stopped then return script
  let mut facts := "facts:"
  for k in [before.peer:after.peer] do facts := facts ++ s!"{j}/{k}=1,"
  for k in [before.third:after.third] do facts := facts ++ s!"2/{k}={2*k+1},"
  if !before.installed && after.installed then facts := facts ++ s!"L2/{after.third},"
  let route := if sampled then s!":={j}" else ""
  script := (script.read s!"drain:{i}" facts).doStep s!"send:{i}{route}"
  if p.toA.isEmpty then script := script.doStep "empty:1:0"
  if p.toB.isEmpty then script := script.doStep "empty:0:1"
  return script

/-- One fair continuation from each state, bounded in rounds, with ordinary
    traffic still running. Finish, service both channels and attempt a tick. -/
def service (initial : Pair) (limit : Nat) : Bool := Id.run do
  let mut p := initial
  let target := limit + 1
  for _ in [:12] do
    if p.a.worker.committed.length ≥ target && p.b.worker.committed.length ≥ target &&
        (p.hostSeal.isNone || p.b.installed) then
      return p.a.worker.committed.take target == p.b.worker.committed.take target &&
        [p.a.worker, p.b.worker].all fun v => (List.range target).all (actualAt v)
    for code in "fFrRcCpPaA".toList do
      if let some (_, next) := (p.actions (target+1)).find? (·.1 == code) then
        if !validEdge p next code then return false
        p := next
  return false

def controls : IO Unit := do
  let v : View := { sampled := 1, peer := 1, third := 1, confirmed := 1, pending := some 0,
                    history := [⟨true, some 1, false⟩] }
  let gone := { v with third := 0, cutoff := some 0, history := [⟨true, none, true⟩] }
  unless legal {} v && legal {} gone do throw (IO.userError "valid observations rejected")
  if legal {} { v with history := [⟨true, some 0, false⟩] } ||
      legal {} { gone with history := [⟨true, none, false⟩] } then
    throw (IO.userError "confirmed a prediction or omitted a departure")
  IO.println "Checked press and departure controls"

def explore (out : IO.FS.Handle) (limit : Nat) : IO Unit := do
  let mut seen : Std.HashSet Pair := {({} : Pair)}
  let mut queue : Array (Pair × String × Trace.Script) := #[({}, "", setup 1 limit)]
  let mut cursor := 0
  let mut edges := 0
  let mut corrections := 0
  let mut witnesses : Std.HashMap String String := {}
  while cursor < queue.size do
    let (p, path, script) := queue[cursor]!
    cursor := cursor + 1
    unless service p limit do throw (IO.userError s!"failed to recover: {path}")
    for (code, next) in p.actions limit do
      let trail := path.push code
      unless validEdge p next code do throw (IO.userError s!"unsafe transition {trail}")
      let extended := play script p next code
      (inspect extended next).write out trail
      edges := edges + 1
      let n := if code.isUpper then next.b else next.a
      if !next.stopped && n.worker.pending.isNone && n.worker.tip == limit &&
          n.worker.history[limit-1]? != some (n.refresh.frame (limit-1)) then
        let ask := if code.isUpper then 'A' else 'a'
        let some (_, fixed) := (next.actions (limit+1)).find? (·.1 == ask) | throw (IO.userError "missing ask")
        let v := if code.isUpper then fixed.b.worker else fixed.a.worker
        unless validEdge next fixed ask && v.pending == some (limit-1) do
          throw (IO.userError s!"bad correction: {trail}")
        (inspect (play extended next fixed ask) fixed).write out (trail.push ask)
        corrections := corrections + 1
      if !next.stopped && !seen.contains next then
        queue := queue.push (next, trail, extended)
        seen := seen.insert next
      for (name, reached) in [
          ("stop while busy", code == 'R' && p.guestSeal.isNone && p.b.worker.pending.isSome),
          ("authority loss", next.stopped && p.guestSeal.isSome && !p.b.installed),
          ("commit before delivery", next.a.installed && !next.b.installed),
          ("upload", next.a.third > p.a.third && code == 'r'),
          ("download", next.b.third > p.b.third && code == 'R'),
          ("ordinary confirmation", next.hostSeal.isNone && next.b.worker.committed.length == limit),
          ("late packet", code == 'C' && next == p),
          ("worker behind commit", next.b.installed && next.b.worker.pending.isSome)] do
        if reached then witnesses := witnesses.insertIfNew name trail
  IO.println s!"{seen.size} game states, {edges} transitions, {corrections} final corrections"
  for (name, path) in witnesses.toList do IO.println s!"{name}: {path}"
  unless witnesses.size == 8 && corrections > 0 do throw (IO.userError "missing coverage witness")
  IO.println "Checked game edges and service continuations"

/-- A loses C, issues speculative work and then hears from B. B was
    already able to simulate C's first input before receiving the Stop. -/
def crossedLoss (out : IO.FS.Handle) : IO Unit := do
  let mut p : Pair := {}
  let mut s := setup 1 2
  for c in "dafCPApafFRrrRafPAFp".toList do
    let some (_, t) := (p.actions 3).find? (·.1 == c) | throw (IO.userError s!"unavailable move {c}")
    unless validEdge p t c do throw (IO.userError "unsafe crossed loss")
    s := inspect (play s p t c) t
    p := t
  unless p.a.third == 1 && p.b.installed && p.b.worker.confirmed ≥ 2 do
    throw (IO.userError "lost early press")
  s.write out "@crossed"

def main (args : List String) : IO Unit := do
  let [file, depth] := args | throw (IO.userError "expected trace file and depth")
  controls
  checkProjections
  IO.FS.withFile file .write fun out => do
    explore out depth.toNat!
    crossedLoss out
    Directed.all out
    Departure.all out
    IO.println "Checked directed schedules"
