import Recovery

namespace Plan

/-- The record on authority input `t` schedules removal two ticks later. -/
def scheduled (t : Nat) := t + 2

/-- Losing the client can move the departure earlier, never later. -/
def cutoff (planned : Option Nat) (frozen : Nat) := min (planned.getD frozen) frozen

/-- The issuing input might still be in flight when recovery finishes. -/
def learn (current : Option Nat) (announced : Nat) : Option Nat :=
  some (min (current.getD announced) announced)

/-- A press, an absence and the one tick on which a client leaves have
    different effects in the game. -/
def frame (stop : Option Nat) (tick : Nat) : Option Nat × Bool :=
  (if stop.all (tick < ·) then some (2 * tick + 1) else none, stop == some tick)

/-- If the game confirmed through the issuing input, it necessarily
    received the instruction on that input. A recovery can then move the
    departure earlier only outside the confirmed prefix. -/
theorem stable (t frozen confirmed : Nat) (seen : Bool)
    (reported : confirmed ≤ frozen) (received : t < confirmed → seen = true) :
    let planned := scheduled t
    let effective := cutoff (some planned) frozen
    learn (some effective) planned = some effective ∧
    ∀ tick < confirmed, frame (if seen then some planned else none) tick = frame (some effective) tick := by
  dsimp [scheduled, cutoff]
  constructor
  · simp [learn]
  intro tick h
  by_cases earlier : frozen < t + 2
  · have hp : tick < t + 2 := by omega
    have hf : tick < frozen := by omega
    rw [show min (t+2) frozen = frozen by omega]
    cases seen <;> simp [frame, hp, hf, beq_eq_false_iff_ne.mpr (Nat.ne_of_gt hf),
      beq_eq_false_iff_ne.mpr (Nat.ne_of_gt hp)] <;> omega
  rw [show min (t + 2) frozen = t + 2 by omega]
  cases seen with
  | true => rfl
  | false =>
    simp at received
    simp [frame] <;> omega

/- D's instruction is on input 0, H's on input 1. The other participants
   must all be ready, so we track their joint readiness in one row. -/
inductive Target where
  | d | h
  deriving BEq, Hashable, Inhabited, Repr

def Target.input : Target → Nat
  | .d => 0
  | .h => 1

structure Voter where
  /-- The contiguous prefix of the authority's two instructions. -/
  known : Nat := 0
  /-- Each flag means every required input has arrived, including the last. -/
  dataD : Bool := false
  dataH : Bool := false
  votedD : Bool := false
  votedH : Bool := false
  deriving BEq, Hashable, Inhabited, Repr

def Voter.voted (v : Voter) (t : Target) := if t == .d then v.votedD else v.votedH

def Voter.steps (v : Voter) : List Voter := Id.run do
  let mut next := []
  if v.known < 2 then next := { v with known := v.known + 1 } :: next
  if !v.dataD then next := { v with dataD := true } :: next
  if !v.dataH then next := { v with dataH := true } :: next
  if !v.votedD && v.known > 0 && v.dataD then next := { v with votedD := true } :: next
  if !v.votedH && v.known > 1 && v.dataH then next := { v with votedH := true } :: next
  return next

inductive Route where
  | attached | lost | closed
  deriving BEq, Hashable, Inhabited, Repr

structure Group where
  survivors : Voter := {}
  d : Voter := {}
  h : Voter := {}
  routeD : Route := .attached
  routeH : Route := .attached
  deriving BEq, Hashable, Inhabited, Repr

namespace Group

def recovering (s : Group) := s.routeD == .lost || s.routeH == .lost

def eligible (s : Group) (t : Target) :=
  !s.recovering && s.survivors.voted t &&
  (s.routeD == .closed || s.d.voted t) && (s.routeH == .closed || s.h.voted t)

def moves (s : Group) : List Group := Id.run do
  let mut next := []
  if s.routeD == .attached then next := { s with routeD := .lost } :: next
  if s.routeH == .attached then next := { s with routeH := .lost } :: next
  if s.recovering then
    -- The separate recovery search checks transfer and commitment. Here
    -- we resume only after all lost clients have been removed together.
    let finish (r : Route) := if r == .lost then Route.closed else r
    return { s with routeD := finish s.routeD, routeH := finish s.routeH } :: next
  if s.routeD == .attached && s.eligible .d then next := { s with routeD := .closed } :: next
  if s.routeD == .closed && s.routeH == .attached && s.eligible .h then next := { s with routeH := .closed } :: next
  for survivors in s.survivors.steps do next := { s with survivors } :: next
  if s.routeD == .attached then
    for d in s.d.steps do next := { s with d } :: next
  if s.routeH == .attached then
    for h in s.h.steps do next := { s with h } :: next
  return next

def sufficient (s : Group) (t : Target) :=
  let voters := [s.survivors] ++ (if s.routeD != .closed then [s.d] else []) ++
    (if s.routeH != .closed then [s.h] else [])
  voters.all fun v => v.known > t.input && v.voted t && (if t == .d then v.dataD else v.dataH)

def rank (s : Group) : Nat :=
  let score (r : Route) := match r with | .attached => 0 | .lost => 1 | .closed => 2
  [s.survivors, s.d, s.h].foldl (fun n v => n + v.known + v.dataD.toNat + v.dataH.toNat +
    v.votedD.toNat + v.votedH.toNat) (score s.routeD + score s.routeH)

end Group

def explore : IO Unit := do
  let mut seen : Std.HashSet Group := {({} : Group)}
  let mut queue : Array Group := #[{}]
  let mut cursor := 0
  let mut edges := 0
  let mut earlier := false
  let mut laterReady := false
  let mut interrupted := false
  while cursor < queue.size do
    let s := queue[cursor]!
    cursor := cursor + 1
    if s.routeD == .closed && s.routeH == .closed then continue
    let mut progress := false
    for next in s.moves do
      edges := edges + 1
      if next.rank ≤ s.rank then throw (IO.userError s!"possible release cycle: {repr s}")
      if next.routeD == .closed && s.routeD == .attached then
        if s.recovering || !s.sufficient .d then throw (IO.userError s!"early D release: {repr s}")
        if s.routeH == .attached && s.d.known == 1 then earlier := true
      if next.routeH == .closed && s.routeH == .attached then
        if s.recovering || !s.sufficient .h then throw (IO.userError s!"early H release: {repr s}")
        if s.routeD != .closed then throw (IO.userError "release out of order")
      if s.routeD == .attached && s.eligible .h && !s.eligible .d then laterReady := true
      if !next.recovering then progress := true
      if s.recovering && next.routeH == .attached && next.eligible .h then interrupted := true
      if !seen.contains next then
        seen := seen.insert next
        queue := queue.push next
    if !progress then throw (IO.userError s!"release blocked: {repr s}")
  IO.println s!"{seen.size} route states, {edges} transitions"
  unless earlier && laterReady && interrupted && seen.size == 61731 && edges == 159611 do
    throw (IO.userError "incomplete release search")

/-- Given all required inputs and an instruction on `t`, a survivor can
    publish through that departure. A delayed instruction after recovery
    must not change an earlier removal or add a second one. -/
def history (d h : Nat) : String := Id.run do
  let mut result := ""
  for tick in [:4] do
    for stop in [d, h] do
      let (value, left) := frame (some stop) tick
      result := result ++ (if left then "L" else if value.isSome then "+" else "-")
  return result

def recover (frozen : Nat) : IO String := do
  let mut effective := []
  for t in [:2] do
    let planned := scheduled t
    let n := cutoff (some planned) frozen
    let some learned := learn (some n) planned | throw (IO.userError "missing cutoff")
    if learned != n then throw (IO.userError "late packet changed a cutoff")
    let mut left := 0
    for tick in [:4] do
      let (value, removed) := frame (some learned) tick
      if removed then left := left + 1
      if value.isSome != (tick < frozen && tick < t + 2) then
        throw (IO.userError "requested an unavailable press or discarded a confirmed one")
    unless left == 1 do throw (IO.userError "expected exactly one removal")
    effective := effective ++ [learned]
  let [d, h] := effective | throw (IO.userError "missing effective boundaries")
  return history d h

/-- B is still missing D's final press. D has not heard about H's later
    departure. Only B's receipt must delay release of D. -/
def overlap : IO String := do
  let complete : Voter := ⟨2, true, true, true, true⟩
  let s : Group := {
    survivors := { complete with dataD := false, votedD := false },
    d := ⟨1, true, true, true, false⟩, h := complete }
  if s.eligible .d then throw (IO.userError "early release")
  let ready := { s with survivors := complete }
  unless ready.eligible .d && !ready.eligible .h do throw (IO.userError "wrong quorum")
  let released := { ready with routeD := Route.closed }
  unless released.eligible .h do throw (IO.userError "waiting for a released machine")
  return history (scheduled 0) (scheduled 1)

/-- The authority counts a vote only when it arrives. In particular, a
    voter can have every input from D before learning of D's departure. -/
def readyForD : Voter := { known := 1, dataD := true, votedD := true }

def targetLast : IO String := do
  let waiting : Group := {
    survivors := readyForD, h := readyForD, d := { dataD := true } }
  let informed := { waiting with d.known := 1 }
  let voted := { informed with d := readyForD }
  unless waiting.moves.contains informed && informed.moves.contains voted &&
      !waiting.eligible .d && !informed.eligible .d && voted.eligible .d do
    throw (IO.userError "D must receive the instruction and vote before release")
  return s!"{(waiting.eligible .d).toNat}:{(informed.eligible .d).toNat}:{(voted.eligible .d).toNat}"

/-- While A is recovering H, B's earlier vote completes the quorum for D.
    A must install H's removal before releasing D. The recovery graph names
    the lost stream D and the extra survivor H, so swap those two roles here. -/
def voteDuringRecovery : IO String := do
  let waiting : Group := {
    survivors := { readyForD with votedD := false }, d := readyForD, h := readyForD }
  let lost := { waiting with routeH := Route.lost }
  -- This vote was already in flight. The route search pauses new votes
  -- during recovery, so deliver this one explicitly.
  let voted := { lost with survivors := readyForD }
  unless waiting.moves.contains lost && !waiting.eligible .d && !voted.eligible .d do
    throw (IO.userError "vote released D before recovery finished")

  let localEnd := scheduled 0
  let guest : Recovery.Node := { received := ⟨4, localEnd⟩, confirmed := 3 }
  let mut s := Recovery.initial { guest with confirmed := 4 } guest guest
  let frozen := s!"{s.a.confirmed}:{s.b.confirmed}:{s.holder.confirmed}:{s.holder.received.h}"
  for action in ["prepare B", "prepare H", "finish A", "finish B", "finish H", "report B"] do
    s ← s.follow action
  if s.decision.isSome then throw (IO.userError "missing D's report")
  s ← s.follow "report H"
  s ← s.follow "commit"
  let some stop := s.decision | throw (IO.userError "missing recovery decision")
  let committed := { voted with routeH := Route.closed }
  unless voted.moves.contains committed && committed.eligible .d do
    throw (IO.userError "complete quorum did not release D after commitment")

  s ← s.follow "install B"
  if s.installedH.isSome then throw (IO.userError "D installed B's message")
  -- D still participates in recovery, but did not supply its own inputs
  -- for ticks 2 and 3. It needs all four inputs from the lost stream.
  unless s.holder.received.h ≥ cutoff (some localEnd) stop && s.holder.received.h < stop do
    throw (IO.userError "expected D's stream to end before H's cutoff")
  s ← s.follow "install H"
  unless s.complete do throw (IO.userError "incomplete installation")
  let release := if committed.eligible .d then "D" else ""
  let notices (installed : Option Nat) := if installed.isSome then "H" ++ release else ""
  return s!"{frozen}:{(voted.eligible .d).toNat}:{notices s.decision}:{notices s.installedB}:{notices s.installedH}:{stop}"

/-- At one checksum per tick, the oldest unsent reports fall out of a
    128-entry queue. Gameplay continues even when the queue is full. -/
def checksumTrace : String :=
  let reports := List.range' 1 131
  let kept := reports.drop (reports.length - 128)
  String.intercalate "," (kept.map toString)

#print axioms stable

end Plan
