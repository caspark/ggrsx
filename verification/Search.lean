import Model

structure Pair where
  a : View := {}
  b : View := {}
  deriving BEq, Hashable, Inhabited

def Pair.disagree (p : Pair) : Bool :=
  (p.a.committed.zip p.b.committed).any fun (x, y) => x.third != y.third || x.left != y.left

/-- The environment can withhold either survivor's inputs or its latest
    report indefinitely. Only controls already sampled can be delivered. -/
def choices (v other : View) : List (Char × View.Action) := Id.run do
  let mut moves := []
  if v.pending.isSome then moves := ('f', .finish) :: moves
  else if v.tip < 2 then moves := ('a', .ask) :: moves

  if other.sampled > v.peer then moves := ('p', .receivePeer other.sampled) :: moves
  if v.third < 2 then moves := ('c', .receiveThird) :: moves

  if v.cutoff.isNone then moves := ('d', .report v.third) :: moves
  if let some n := other.cutoff then moves := ('r', .report n) :: moves
  return moves

/-- Check the actual presses and membership independently of how `issue`
    predicts missing values. A prediction must never pass for a real press. -/
def confirmedInput (v : View) (n : Nat) : Bool :=
  let f := v.history[n]?.getD default
  if !f.peer || n ≥ v.peer then false
  else match v.cutoff with
    | some stop =>
      if n ≥ stop then f.third.isNone && f.left == (n == stop)
      else n < v.third && f.third == some true && !f.left
    | none => n < v.third && f.third == some true && !f.left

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
    | some start => start ≥ old.committed.length && start ≥ v.completed - 1 && start ≤ v.completed &&
        v.completed == old.completed && v.committed == old.committed
    | none => v.completed == v.tip && v.committed.length == v.confirmed
  immutable && committed && actual && retained

/-- One opportunity to finish work and advance, with no further loss.
    Each side receives only the input the other side had already sampled. -/
def serviced (v peer : View) : View := Id.run do
  let mut result := v
  if result.pending.isSome then result := result.step .finish

  for _ in [:2 - result.third] do result := result.step .receiveThird
  if result.peer < peer.sampled then result := result.step (.receivePeer peer.sampled)

  -- A third sample allows the last prediction to be corrected. We only
  -- require the two ticks for which C actually supplied inputs.
  if result.confirmed < 2 then result := result.step .ask
  return result

def canResume (p : Pair) : Bool := Id.run do
  if p.a.cutoff.isSome || p.b.cutoff.isSome then return true
  let mut state := p
  for _ in [:4] do
    state := ⟨serviced state.a state.b, serviced state.b state.a⟩
  return [state.a, state.b].all fun v => v.committed.length ≥ 2 &&
    (v.committed.take 2).all (· == Frame.mk true (some true) false)

def flag (b : Bool) := if b then "1" else "0"

def encode (f : Frame) : String :=
  flag f.peer ++ (f.third.map flag).getD "-" ++ flag f.left

def opt (x : Option Nat) := (x.map toString).getD "-"

/-- Only observations available to the application are compared. The two
    input prefixes are implicit in the actions that delivered them. -/
def showView (v : View) : String :=
  let history := String.join (v.history.map encode)
  let committed := String.join (v.committed.map encode)
  s!"{v.sampled}:{v.known}:{v.confirmed}:{opt v.pending}:{v.completed}:{flag v.cutoff.isSome}:{opt v.failed}:{history}:{committed}"

def explore (out : IO.FS.Handle) : IO Unit := do
  let mut seen : Std.HashSet Pair := {({} : Pair)}
  let mut queue : Array (Pair × String) := #[({}, "")]
  let mut cursor := 0
  let mut edges := 0
  let mut finalRequests := 0
  let mut witnesses : Std.HashMap String String := {}

  while cursor < queue.size do
    let (p, path) := queue[cursor]!
    cursor := cursor + 1
    if p.a.failed.isSome || p.b.failed.isSome then continue
    unless canResume p do throw (IO.userError s!"stalled after delivery resumed: {path}")

    for swap in [false, true] do
      let (old, other) := if swap then (p.b, p.a) else (p.a, p.b)
      for (code, move) in choices old other do
        let v := old.step move
        let next : Pair := if swap then ⟨other, v⟩ else ⟨v, other⟩
        let trail := path.push (if swap then code.toUpper else code)

        unless legal old v do throw (IO.userError s!"unsafe local transition {trail}")
        if code == 'a' && !correctRestore old v then
          throw (IO.userError s!"wrong restore snapshot {trail}")
        if next.a.third == next.b.third && next.disagree then
          throw (IO.userError s!"different commitments with equal receipt of C's inputs: {trail}")

        out.putStrLn s!"{trail} {showView next.a} {showView next.b}"

        -- Ask for the correction before merging paths. Two observers can
        -- reach the same cutoff by an initial report or a later revision.
        if v.failed.isNone && v.pending.isNone && v.tip == 2 && v.history[1]? != some (v.frame 1) then
          let corrected := v.step .ask
          let request := trail.push (if swap then 'A' else 'a')
          unless legal v corrected && correctRestore v corrected &&
              corrected.pending == some 1 && corrected.history[1]? == some (v.frame 1) do
            throw (IO.userError s!"missed correction at tick 1: {request}")

          let (a, b) := if swap then (other, corrected) else (corrected, other)
          out.putStrLn s!"{request} {showView a} {showView b}"
          finalRequests := finalRequests + 1
          if old.cutoff == some 2 && v.cutoff == some 1 && corrected.tip == 2 then
            witnesses := witnesses.insertIfNew "departure correction at tick 1" request
          if v.cutoff.isNone && other.cutoff.isNone && corrected.confirmed == 2 then
            witnesses := witnesses.insertIfNew "press correction at tick 1" request

        edges := edges + 1
        if !seen.contains next then
          queue := queue.push (next, trail)
          seen := seen.insert next

        for (label, reached) in [
            ("correction only", code == 'a' && v.pending.isSome && old.tip == v.tip),
            ("shorter report while busy", old.pending.isSome && old.cutoff.isSome && old.cutoff != v.cutoff),
            ("same departure tick", v.cutoff == some 1 && other.cutoff == some 1 &&
              v.committed.length == 2 && other.committed.length == 2 && !next.disagree),
            ("disagreement before failure", next.disagree && v.failed.isNone),
            ("failure after disagreement", p.disagree && v.failed.isSome),
            ("failure while busy", v.failed.isSome && old.pending.isSome),
            ("duplicate past confirmation", code == 'r' && v.cutoff.any (· < v.confirmed) && v.failed.isNone),
            ("agreement after unequal delivery", v.third != other.third && v.cutoff.isSome &&
              v.committed.length == 2 && other.committed.length == 2 && !next.disagree)] do
          if reached && !witnesses.contains label then witnesses := witnesses.insert label trail

  IO.println s!"{seen.size} states, {edges} transitions, {finalRequests} final requests"
  for (label, path) in witnesses.toList do IO.println s!"{label}: {path}"
  unless witnesses.size == 10 do throw (IO.userError "missing coverage witness")
  unless seen.size == 52304 && edges == 282712 && finalRequests == 22248 do
    throw (IO.userError "unexpected graph size")

/-- The checks must reject a guessed release and an omission of the removal. -/
def negativeControls : IO Unit := do
  let ready : View := { sampled := 1, peer := 1, third := 1, confirmed := 1, pending := some 0 }
  let pressed : Frame := ⟨true, some true, false⟩
  let v := { ready with history := [pressed] }
  unless legal {} v do throw (IO.userError "valid press rejected")
  if legal {} { v with history := [{ pressed with peer := false }] } then
    throw (IO.userError "confirmed a guessed release")

  let gone := { v with cutoff := some 0, history := [⟨true, none, true⟩] }
  unless legal {} gone do throw (IO.userError "valid departure rejected")
  if legal {} { gone with history := [⟨true, none, false⟩] } then
    throw (IO.userError "missed a departure")

def main (args : List String) : IO Unit := do
  let [file] := args | throw (IO.userError "expected a trace file path")
  negativeControls
  IO.FS.withFile file .write explore
