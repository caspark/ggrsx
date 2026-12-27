import Trace
import Plans
import Window
import Model
import Recovery

/- Here A and B are the two survivors, C the client that leaves. The
   schedule delivers one reliable message at a time in each direction. -/
inductive Message where
  | prepare | receipt | frozen | fetch | data | commit
  deriving BEq, Hashable, Inhabited

structure Pair where
  a : View := {}
  b : View := {}
  /-- The authority learned that C's reliable connection closed. -/
  started : Bool := false
  /-- B received the corresponding prepare message. -/
  notified : Bool := false
  readyA : Bool := false
  readyB : Bool := false
  report : Bool := false
  toA : List Message := []
  toB : List Message := []
  stopped : Bool := false
  deriving BEq, Hashable, Inhabited

namespace Pair

def cut (p : Pair) := max p.a.confirmed p.b.confirmed

def frozenA (p : Pair) := p.started && p.a.cutoff.isNone

def frozenB (p : Pair) := p.notified && p.b.cutoff.isNone

/-- No decision can reach B before A has the data needed at both ends. -/
def gather (p : Pair) : Pair :=
  if !p.readyA || !p.report then p
  else if p.a.third < p.cut then { p with toB := [.fetch] }
  else { p with
    a := p.a.step (.installCut p.cut)
    toB := List.replicate (p.cut - p.b.third) .data ++ [.commit] }

def actions (p : Pair) (limit : Nat) : List (Char × Pair) := Id.run do
  if p.stopped then return []
  let mut result := []
  for guest in [false, true] do
    let (v, peer, frozen) := if guest then (p.b, p.a, p.frozenB) else (p.a, p.b, p.frozenA)
    let localStep (code : Char) (a : View.Action) :=
      if guest then (code.toUpper, { p with b := v.step a }) else (code, { p with a := v.step a })

    if v.pending.isSome then result := localStep 'f' .finish :: result
    else if frozen then
      if guest then
        let next := if p.readyB then p else { p with readyB := true, toA := [.receipt, .frozen] }
        result := ('A', next) :: result
      else
        let next := if p.readyA then p else gather { p with readyA := true }
        result := ('a', next) :: result
    else if v.tip < limit then result := localStep 'a' .ask :: result

    if v.peer < peer.sampled then result := localStep 'p' (.receivePeer peer.sampled) :: result
    if v.third < limit then
      let next := localStep 'c' .receiveThird
      result := (next.1, if frozen then p else next.2) :: result

  if !p.started then result := ('d', { p with started := true, toB := [.prepare] }) :: result
  if let msg :: tail := p.toA then
    let next := { p with toA := tail }
    let delivered := match msg with
      | .receipt => next
      | .frozen => gather { next with report := true }
      | .data =>
        let repaired := { next with a := next.a.step .receiveThird }
        if tail.isEmpty then repaired.gather else repaired
      | _ => panic! "invalid message for A"
    result := ('r', delivered) :: result
  if let msg :: tail := p.toB then
    let next := { p with toB := tail }
    let delivered := match msg with
      | .prepare => { next with notified := true }
      | .fetch => { next with toA := List.replicate (p.cut - p.a.third) .data }
      | .data => { next with b := next.b.step .receiveThird }
      | .commit => { next with b := next.b.step (.installCut (p.a.cutoff.getD 0)) }
      | _ => panic! "invalid message for B"
    result := ('R', delivered) :: result
  return ('X', { p with stopped := true }) :: result

end Pair

/-- Check the actual presses and membership independently of how `issue`
    predicts missing values. A prediction must never pass for a real press. -/
def confirmedInput (v : View) (n : Nat) : Bool :=
  let f := v.history[n]?.getD default
  if !f.peer || n ≥ v.peer then false
  else match v.cutoff with
    | some stop =>
      if n ≥ stop then f.third.isNone && f.left == (n == stop)
      else n < v.third && f.third == some (2 * n + 1) && !f.left
    | none => n < v.third && f.third == some (2 * n + 1) && !f.left

/-- Restore the snapshot just before the first changed input. If nothing
    changed, any new work must start at the old tip. -/
def correctRestore (old v : View) : Bool :=
  match v.pending with
  | none => old.history == v.history
  | some start => start < v.tip && old.history.take start == v.history.take start &&
      old.history[start]? != v.history[start]?

def legal (old v : View) : Bool :=
  let immutable := v.history.take old.confirmed == old.history.take old.confirmed
  let committed := v.history.take v.committed.length == v.committed &&
    v.committed.take old.committed.length == old.committed
  let actual := (List.range v.confirmed).all (confirmedInput v)

  -- A game can discard snapshots before the last completed confirmation.
  let retained := match v.pending with
    | some start => start ≥ old.committed.length && start ≥ v.completed - v.prediction && start ≤ v.completed &&
        v.completed == old.completed && v.committed == old.committed
    | none => v.completed == v.tip && v.committed.length == v.confirmed
  immutable && committed && actual && retained

/-- C plays ahead of both survivors, sending distinct presses. Each link
    retains its own queue of C packets. -/
def setup (prediction : Nat) (replay := 0) : Trace.Script := Id.run do
  let mut s := Trace.start [0, 1, 2] (fun id => if id == 2 then 8 else prediction) (replay := fun id => if id == 1 then replay else 0)
  for tick in [:6] do
    s := s.doStep s!"ask:2:{2*tick+1} finish:2:0 send:2:+0:+1"
  return s

def showView (v : View) (guest frozen : Bool) : String :=
  let encode (f : Frame) :=
    let (a, b) := if guest then (f.peer.toNat, 1) else (1, f.peer.toNat)
    let c := (f.third.map fun n => s!"2={n},").getD ""
    let change := if f.left then "L2," else ""
    s!"0={a},1={b},{c}{change};"
  Trace.view v.sampled v.known v.confirmed v.pending v.completed frozen
    (v.history.map encode) (v.committed.map encode)

def inspect (s : Trace.Script) (p : Pair) (distance := 0) :=
  let boundary := min p.b.confirmed (p.b.tip - distance)
  let kept := p.b.completed - distance
  let b := { p.b with
    confirmed := boundary, committed := p.b.committed.take kept,
    pending := p.b.pending.map (min kept) }
  (s.read "view:0" (showView p.a false p.frozenA)).read "view:1" (showView b true p.frozenB)

/-- Translate each enabled move, including stuttering deliveries. Poll the
    acting session before handing the next move to the environment. -/
def play (s : Trace.Script) (old p : Pair) (code : Char) :=
  let i := code.isUpper.toNat
  let j := 1 - i
  let command := match code.toLower with
    | 'a' => s!"ask:{i}:1"
    | 'f' => s!"finish:{i}:0"
    | 'p' => s!"packet:{j}:{i}"
    | 'c' => s!"packet:2:{i}"
    | 'd' => s!"lost:{i}:2"
    | 'x' => s!"lost:{i}:0"
    | 'r' => s!"pop:{j}:{i} receive:{j}:{i}"
    | _ => panic! "invalid move"
  let departed := old.a.cutoff != p.a.cutoff || old.b.cutoff != p.b.cutoff
  let events := if p.stopped then "failed," else if departed then "lost2," else ""
  let sampled := old.a.sampled != p.a.sampled || old.b.sampled != p.b.sampled
  let route := if sampled then s!":={j}" else ""
  let next := ((s.doStep command).read s!"events:{i}" ("events:" ++ events)).doStep s!"send:{i}{route}"
  -- No unrelated control traffic in this game. A Prepare cannot report
  -- an unfinished worker, even on paths that stop before the next ask.
  let next := if p.toA.isEmpty then next.doStep "empty:1:0" else next
  if p.toB.isEmpty then next.doStep "empty:0:1" else next

def decisionValid (old p : Pair) : Bool :=
  if old.a.cutoff.isSome then old.a.cutoff == p.a.cutoff
  else match p.a.cutoff with
    | none => true
    | some n => p.readyA && p.report && p.a.third ≥ n &&
      [old.a, old.b].all (·.confirmed ≤ n) && [old.a, old.b].any (·.confirmed == n)

def check (old p : Pair) (code : Char) (trail : String) : IO Unit := do
  for (v, next) in [(old.a, p.a), (old.b, p.b)] do
    if next.failed.isSome || !legal v next then throw (IO.userError s!"unsafe local transition {trail}")
    if v.cutoff.isSome && v.cutoff != next.cutoff then throw (IO.userError s!"revoked cutoff {trail}")
  if code == 'a' && !correctRestore old.a p.a || code == 'A' && !correctRestore old.b p.b then
    throw (IO.userError s!"wrong restore snapshot {trail}")
  unless decisionValid old p do throw (IO.userError s!"invalid frozen cutoff {trail}")
  if let some n := p.b.cutoff then
    unless p.a.cutoff == some n && p.b.third ≥ n do throw (IO.userError s!"unsafe installation {trail}")
  let common := min p.a.confirmed p.b.confirmed
  if p.a.history.take common != p.b.history.take common then throw (IO.userError s!"disagreement {trail}")

def emit (out : IO.FS.Handle) (old p : Pair) (trail : String) (code : Char)
    (s : Trace.Script) : IO Trace.Script := do
  check old p code trail
  let next := play s old p code
  (inspect next p).write out trail
  return next

/-- A always samples first. In the first run B receives four more inputs
    from C than A does. In the second run A receives four more than B. -/
def sixTicks (out : IO.FS.Handle) (behind : Bool) : IO Unit := do
  let mut p : Pair := { a.prediction := 8, b.prediction := 8 }
  let mut script := setup 8
  let mut path := if behind then "1" else "2"
  let mut sequence := ""
  for i in [:6] do
    if !behind || i < 2 then sequence := sequence.push 'c'
    if behind || i < 2 then sequence := sequence.push 'C'
    sequence := sequence ++ "afPAFp"
  sequence := sequence ++ "dRaArr" ++ (if behind then "RrrrrR" else "RRRR") ++ "afPAFp"
  for code in sequence.toList do
    path := path.push code
    let some (_, next) := (p.actions 7).find? (·.1 == code) | throw (IO.userError s!"invalid path {path}")
    script ← emit out p next path code script
    p := next
  unless p.a.cutoff == some (if behind then 6 else 5) && p.b.committed.length == 7 do
    throw (IO.userError s!"failed to recover {path}")

/-- Run one fair schedule after delays end. Finish workers before asking
    again and make progress on both channels in every round. -/
def service (start : Pair) : Bool := Id.run do
  let mut p := start
  for _ in [:12] do
    -- Every starting tip and any departure boundary are at most two.
    -- A committed third tick therefore requires fresh simulation work.
    if p.a.committed.length ≥ 3 && p.b.committed.length ≥ 3 &&
        (!p.started || p.b.cutoff.isSome) then
      return p.a.committed.take 3 == p.b.committed.take 3 &&
        [p.a, p.b].all fun v => (List.range 3).all (confirmedInput v)
    for code in "fFrRcCpPaA".toList do
      if let some (_, next) := (p.actions 4).find? (·.1 == code) then
        if !legal p.a next.a || !legal p.b next.b || !decisionValid p next then return false
        if code == 'a' && !correctRestore p.a next.a || code == 'A' && !correctRestore p.b next.b then
          return false
        p := next
  return false

/-- In the old disagreement trace, A sampled after deciding C had left.
    Now that first request freezes A. B has C's press but cannot confirm
    it without A's input. Both games eventually commit the removal at zero. -/
def formerDisagreement (out : IO.FS.Handle) : IO Unit := do
  let mut p : Pair := {}
  let mut script := setup 1
  let mut path := "0"
  for code in "daCARFArrRafPAFpaf".toList do
    path := path.push code
    let some (_, next) := (p.actions 2).find? (·.1 == code) | throw (IO.userError s!"invalid path {path}")
    script ← emit out p next path code script
    p := next
  for v in [p.a, p.b] do
    unless v.committed[0]? == some (Frame.mk true none true) do
      throw (IO.userError s!"incompatible commitments: {path}")

/-- B keeps one tick for deliberate replay. Recovery still needs every press
    it simulated with actual inputs, even those inside the replay window. -/
def replayWindow (out : IO.FS.Handle) : IO Unit := do
  let path := "afCPAFpdRaArrRrRafPAF"
  let mut p : Pair := {}
  let mut script := setup 1 1
  for code in path.toList do
    let some (_, next) := (p.actions 2).find? (·.1 == code) | throw (IO.userError s!"invalid path {path}")
    check p next code path
    script := play script p next code
    script := inspect script next 1
    p := next
  unless p.a.cutoff == some 1 && p.b.cutoff == some 1 do
    throw (IO.userError "lost C's press during replay")

  script.write out s!"@replay-{path}"

def negativeControls : IO Unit := do
  let v : View := {
    sampled := 1, peer := 1, third := 1, confirmed := 1, pending := some 0
    history := [⟨true, some 1, false⟩] }
  unless legal {} v do throw (IO.userError "valid press rejected")
  if legal {} { v with history := [⟨true, some 0, false⟩] } then
    throw (IO.userError "confirmed a guessed release")
  let gone := { v with cutoff := some 0, history := [⟨true, none, true⟩] }
  unless legal {} gone do throw (IO.userError "valid departure rejected")
  if legal {} { gone with history := [⟨true, none, false⟩] } then
    throw (IO.userError "missed a departure")

  IO.println "Checked valid and invalid press and departure controls"

/-- Deliver a held prefix after another submission. Dropping the second
    packet must not promote the second sample to an actual input. -/
def heldPrefix (both : Bool) : Trace.Run Unit := do
  Trace.advance 0 11
  Trace.send 0 [] [1]
  Trace.advance 0 12
  Trace.send 0 [] (if both then [1] else [])
  Trace.drain 0 1
  Trace.advance 1 21
  Trace.advance 1 22
  unless (← Trace.game 1).confirmed == (if both then 2 else 1) do
    throw (IO.userError "held prefix changed in transit")

def directed (out : IO.FS.Handle) : IO Unit := do
  let four label play := Trace.run out label [0, 1, 2, 3] play
  for n in [:5] do four s!"@plans-{n}" (Plan.planned (some n) 1)
  four "@overlap" (Plan.planned none 1)
  four "@authority-last" (Plan.planned none 0)
  four "@lagging-leaver" Plan.laggingLeaver
  Trace.run out "@decision-before" [0, 1, 2] (Plan.delayedDecision .before)
  Trace.run out "@decision-during" [0, 1, 2] (Plan.delayedDecision .during)
  Trace.run out "@decision-after" [0, 1, 2] (Plan.delayedDecision .after)
  four "@decision-unrelated" (Plan.delayedDecision .during 3)
  four "@target-last" Plan.targetLast
  four "@vote-during-recovery" (Plan.voteDuringRecovery false)
  four "@kick-after-commit" (Plan.voteDuringRecovery true)
  Trace.run out "@checksums" [0, 1] Plan.checksumTrace (checks := true)
  four "@before" (Recovery.interruption false false)
  four "@after" (Recovery.interruption true false)
  four "@competing-before" (Recovery.interruption false true)
  four "@competing-after" (Recovery.interruption true true)
  four "@defensive-closed" (Recovery.interruption false false true)
  four "@defensive-closed-competing" (Recovery.interruption false true true)
  Trace.run out "@hold-first" [0, 1] (heldPrefix false)
  Trace.run out "@hold-both" [0, 1] (heldPrefix true)
  four "@two" (Recovery.twoStreams true)
  four "@two-reversed" (Recovery.twoStreams false)
  four "@late-report" (Recovery.lateReply false)
  four "@late-data" (Recovery.lateReply true)
  Trace.run out "@window" [0, 1, 2] (windowTrace true) 127 64
  Trace.run out "@window-reversed" [0, 1, 2] (windowTrace false) 127
  replayWindow out

def explore (out : IO.FS.Handle) : IO Unit := do
  let mut seen : Std.HashSet Pair := {({} : Pair)}
  let mut queue : Array (Pair × String × Trace.Script) := #[({}, "", setup 1)]
  let mut cursor := 0
  let mut edges := 0
  let mut corrections := 0
  let mut witnesses : Std.HashMap String String := {}
  while cursor < queue.size do
    let (p, path, script) := queue[cursor]!
    cursor := cursor + 1
    unless service p do throw (IO.userError s!"failed to recover: {path}")
    for (code, next) in p.actions 2 do
      let trail := path.push code
      let extended ← emit out p next trail code script
      edges := edges + 1

      -- Correct the final tick before merging paths. A third sample may
      -- be needed even when the simulation clock will not advance.
      let guest := code.isUpper
      let (v, frozen) := if guest then (next.b, next.frozenB) else (next.a, next.frozenA)
      if !next.stopped && !frozen && v.pending.isNone && v.tip == 2 && v.history[1]? != some (v.frame 1) then
        let ask := if guest then 'A' else 'a'
        let some (_, fixed) := (next.actions 3).find? (·.1 == ask) | throw (IO.userError "missing correction")
        let corrected := if guest then fixed.b else fixed.a
        unless corrected.pending == some 1 && corrected.history[1]? == some (v.frame 1) do
          throw (IO.userError s!"failed to correct tick 1: {trail}")
        let _ ← emit out next fixed (trail.push ask) ask extended
        corrections := corrections + 1

      if !next.stopped && !seen.contains next then
        queue := queue.push (next, trail, extended)
        seen := seen.insert next
      for (name, reached) in [
          ("prepare while busy", code == 'R' && !p.notified && p.b.pending.isSome),
          ("authority loss during recovery", next.stopped && p.frozenB),
          ("authority commits before B", next.a.cutoff.isSome && next.b.cutoff.isNone),
          ("guest supplies a missing press", next.a.third > p.a.third && code == 'r'),
          ("authority supplies a missing press", next.b.third > p.b.third && code == 'R'),
          ("resume without control", !next.started && next.b.committed.length == 2),
          ("correction only", code == 'a' && next.a.pending.isSome && p.a.tip == next.a.tip)] do
        if reached then witnesses := witnesses.insertIfNew name trail

  IO.println s!"{seen.size} game states, {edges} transitions, {corrections} final corrections"
  for (name, path) in witnesses.toList do IO.println s!"{name}: {path}"
  unless witnesses.size == 7 && seen.size == 59568 && edges == 327193 && corrections == 7773 do throw (IO.userError "missing coverage witness")
  IO.println "Checked all game edges, service continuations and seven witnesses"
  formerDisagreement out
  for behind in [false, true] do sixTicks out behind
  directed out

def main (args : List String) : IO Unit := do
  let [file] := args | throw (IO.userError "expected a trace file path")
  negativeControls
  Plan.explore
  Recovery.exploreRecovery
  IO.FS.withFile file .write explore
