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

def flag (b : Bool) := if b then "1" else "0"

def encode (f : Frame) : String :=
  flag f.peer ++ (f.third.map toString).getD "-" ++ flag f.left ++ ","

def opt (x : Option Nat) := (x.map toString).getD "-"

/-- Only observations available to the application are compared. The two
    input prefixes are implicit in the actions that delivered them. -/
def showView (v : View) : String :=
  let history := String.join (v.history.map encode)
  let committed := String.join (v.committed.map encode)
  s!"{v.sampled}:{v.known}:{v.confirmed}:{opt v.pending}:{v.completed}:{flag v.cutoff.isSome}:{history}:{committed}"

def observation (p : Pair) :=
  s!"{showView p.a}:{flag p.frozenA} {showView p.b}:{flag p.frozenB}:{flag p.stopped}"

def check (old p : Pair) (code : Char) (trail : String) : IO Unit := do
  for (v, next) in [(old.a, p.a), (old.b, p.b)] do
    if next.failed.isSome || !legal v next then throw (IO.userError s!"unsafe local transition {trail}")
    if v.cutoff.isSome && v.cutoff != next.cutoff then throw (IO.userError s!"revoked cutoff {trail}")
  if code == 'a' && !correctRestore old.a p.a || code == 'A' && !correctRestore old.b p.b then
    throw (IO.userError s!"wrong restore snapshot {trail}")
  if old.a.cutoff.isNone && p.a.cutoff.isSome then
    unless p.readyA && p.report && p.a.cutoff == some old.cut && p.a.third ≥ old.cut do
      throw (IO.userError s!"premature commitment {trail}")
  if let some n := p.b.cutoff then
    unless p.a.cutoff == some n && p.b.third ≥ n do throw (IO.userError s!"unsafe installation {trail}")
  let common := min p.a.confirmed p.b.confirmed
  if p.a.history.take common != p.b.history.take common then throw (IO.userError s!"disagreement {trail}")

def emit (out : IO.FS.Handle) (old p : Pair) (trail : String) (code : Char) : IO Unit := do
  check old p code trail
  out.putStrLn s!"{trail} {observation p}"

/-- A always samples first. In the first run B receives four more inputs
    from C than A does. In the second run A receives four more than B. -/
def sixTicks (out : IO.FS.Handle) (behind : Bool) : IO Unit := do
  let mut p : Pair := { a.prediction := 8, b.prediction := 8 }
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
    emit out p next path code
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
        if !legal p.a next.a || !legal p.b next.b then return false
        if code == 'a' && !correctRestore p.a next.a || code == 'A' && !correctRestore p.b next.b then
          return false
        p := next
  return false

/-- In the old disagreement trace, A sampled after deciding C had left.
    Now that first request freezes A. B has C's press but cannot confirm
    it without A's input. Both games eventually commit the removal at zero. -/
def formerDisagreement (out : IO.FS.Handle) : IO Unit := do
  let mut p : Pair := {}
  let mut path := "0"
  for code in "daCARFArrRafPAFpaf".toList do
    path := path.push code
    let some (_, next) := (p.actions 2).find? (·.1 == code) | throw (IO.userError s!"invalid path {path}")
    emit out p next path code
    p := next
  for v in [p.a, p.b] do
    unless v.committed[0]? == some (Frame.mk true none true) do
      throw (IO.userError s!"incompatible commitments: {path}")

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

def explore (out : IO.FS.Handle) : IO Unit := do
  let mut seen : Std.HashSet Pair := {({} : Pair)}
  let mut queue : Array (Pair × String) := #[({}, "")]
  let mut cursor := 0
  let mut edges := 0
  let mut corrections := 0
  let mut witnesses : Std.HashMap String String := {}
  while cursor < queue.size do
    let (p, path) := queue[cursor]!
    cursor := cursor + 1
    unless service p do throw (IO.userError s!"failed to recover: {path}")
    for (code, next) in p.actions 2 do
      let trail := path.push code
      emit out p next trail code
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
        emit out next fixed (trail.push ask) ask
        corrections := corrections + 1

      if !next.stopped && !seen.contains next then
        queue := queue.push (next, trail)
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
  formerDisagreement out
  for behind in [false, true] do sixTicks out behind
  for n in [:5] do out.putStrLn s!"@plans-{n} {← Plan.recover n}"
  out.putStrLn s!"@target-last {← Plan.targetLast}"
  out.putStrLn s!"@vote-during-recovery {← Plan.voteDuringRecovery}"
  out.putStrLn s!"@overlap {← Plan.overlap}"
  out.putStrLn s!"@checksums {Plan.checksumTrace}"
  out.putStrLn s!"@before {← Recovery.interruption false false}"
  out.putStrLn s!"@after {← Recovery.interruption true false}"
  out.putStrLn s!"@competing-before {← Recovery.interruption false true}"
  out.putStrLn s!"@competing-after {← Recovery.interruption true true}"
  out.putStrLn s!"@two {← Recovery.twoStreams true}"
  out.putStrLn s!"@two-reversed {← Recovery.twoStreams false}"
  out.putStrLn s!"@late-report {← Recovery.lateReply false}"
  out.putStrLn s!"@late-data {← Recovery.lateReply true}"
  out.putStrLn s!"@window {← windowTrace true}"
  out.putStrLn s!"@window-reversed {← windowTrace false}"

def main (args : List String) : IO Unit := do
  let [file] := args | throw (IO.userError "expected a trace file path")
  negativeControls
  Plan.explore
  Recovery.exploreRecovery
  IO.FS.withFile file .write explore
