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

  IO.println "Checked all voting edges and three witnesses"

open Trace

private def a := 0
private def b := 1
-- D leaves first but sorts after H in a simultaneous removal.
private def h := 2
private def d := 3

/-- Queue each instruction on the next unassigned authority input. -/
def instruct (target : Nat) (voluntary := false) : Run Unit := do
  if voluntary then
    act s!"leave:{target}"
    deliverMessage target a "leave"
  else act s!"kick:{a}:{target}"
  modify fun w => { w with pending := w.pending ++ [(target, voluntary)] }

/-- A delayed instruction after recovery must not change an earlier
    removal or add a second one. -/
def recover (expected : Nat) : Run Unit := do
  let frozen := max (← game a).confirmed (← game b).confirmed
  unless frozen == expected do throw (IO.userError "wrong frozen prefix")
  for i in [d, h] do
    lose i
    prepare b i
  freeze [a, b]
  report b [h, d]
  empty b a

  let mut effective := []
  unless (← get).instructions.map (·.slot) == [0, 1] do throw (IO.userError "missing instruction")
  for p in (← get).instructions do
    let target := p.target
    let planned := p.stop
    let n := cutoff (some planned) frozen
    let some learned := learn (some n) planned | throw (IO.userError "missing cutoff")
    if learned != n then throw (IO.userError "late packet changed a cutoff")
    let mut left := 0
    for tick in [:4] do
      let (value, removed) := frame (some learned) tick
      if removed then left := left + 1
      if value.isSome != (tick < frozen && tick < planned) then
        throw (IO.userError "requested an unavailable press or discarded a confirmed one")
    unless left == 1 do throw (IO.userError "expected exactly one removal")
    effective := (target, learned) :: effective
  install a effective
  for (target, stop) in effective do
    for _ in [(← game b).count target:stop] do
      repair a b target
      inspect b
  commitMessage b frozen
  install b effective
  empty a b
  drain a b
  inspect b

/-- Project knowledge and votes separately. A's readiness is local, but
    B, D and H count only after their votes arrive at the authority. -/
def group : Run Group := do
  let w ← get
  let voter (g : Game) : Voter :=
    let known := (w.instructions.filter (·.slot < g.count a)).length
    ⟨known, g.count d ≥ scheduled 0, g.count h ≥ scheduled 1,
      g.votes.arrived.contains d, g.votes.arrived.contains h⟩
  let x := voter (w.game a)
  let y := voter (w.game b)
  let survivors : Voter := ⟨min x.known y.known, x.dataD && y.dataD, x.dataH && y.dataH,
    x.votedD && y.votedD, x.votedH && y.votedH⟩
  let route (id : Nat) := if w.removed.contains id then Route.closed
    else if w.losses.contains id then Route.lost else Route.attached
  return { survivors, d := voter (w.game d), h := voter (w.game h), routeD := route d, routeH := route h }

/-- One application call can both complete a quorum and release several
    clients. Verify each internal transition before the next external move. -/
def settle : Run Unit := do
  for p in (← get).instructions do
    if (← get).removed.contains p.target then continue
    let before ← group
    let target := if p.target == d then Target.d else Target.h
    unless p.slot == target.input && p.stop == scheduled target.input do
      throw (IO.userError "instruction on wrong input")
    let released ← releaseNext
    unless released == before.eligible target do throw (IO.userError "wrong release quorum")
    if !released then return
    unless before.sufficient target && before.moves.contains (← group) do
      throw (IO.userError "invalid release transition")

/-- Even a participant scheduled to leave next must vote on the current
    departure. H has both instructions, but not D's last press. -/
def laggingLeaver : Run Unit := do
  instruct d true
  instruct h
  for tick in [:2] do
    for i in [d, h, a, b] do
      advance i (i + 1 + 4*tick)
      if i == d && tick == 1 then broadcast i [] [h] else broadcast i
  vote d
  vote b
  settle
  let waiting ← group
  unless waiting.h.known == 2 && !waiting.h.dataD && waiting.routeD == .attached &&
      waiting.d.votedD && waiting.survivors.votedD do throw (IO.userError "expected H to be last")
  empty h a
  empty a d
  events a
  drain d h
  popVote h
  empty a d
  events a
  receiveVote h
  settle
  events a
  release d
  events d

/-- A kick for H is in the held authority prefix. B receives it either
    before or during preparation, or after installing the commitment.
    When D is lost instead, H's kick is still binding during recovery. -/
inductive Arrival where
  | before | during | after
  deriving BEq

def delayedDecision (whenReceived : Arrival) (lost := h) : Run Unit := do
  instruct h
  for n in [:2] do
    advance h (n+1)
    send h [b]
  for n in [:4] do
    if lost == d then
      advance d (n+1)
      send d [b]
    advance a (n+1)
    send a [] [b]
    advance b (n+1)

  lose lost
  if whenReceived == .before then drain a b
  prepare b lost
  if whenReceived == .during then drain a b
  let expected := if whenReceived == .after then 0 else
    if whenReceived == .during && lost == h then 2 else 4
  unless (← game b).known (← get).ids == expected do
    throw (IO.userError "wrong input boundary during preparation")
  inspect b
  if whenReceived == .before then vote b
  empty b a

  let survivors := (← get).ids.erase lost
  if lost == d then prepare h lost
  freeze survivors
  report b [lost]
  if lost == d then report h [lost]

  let w ← get
  let cutoff := (survivors.map fun i => (w.game i).confirmed).max?.getD 0
  unless cutoff == 0 do throw (IO.userError "unexpected confirmed input")
  install a [(lost, cutoff)]
  commitMessage b cutoff
  install b [(lost, cutoff)]
  if whenReceived == .after then drain a b
  inspect b
  if lost == d then vote b
  empty b a
  events b
  advance b 5
  empty b a

/-- A or B is still missing D's final press. D has not heard about H's later
    departure. Only the missing press must delay release of D. -/
def overlap (last : Nat) : Run Unit := do
  for id in [d, h, b] do
    for _ in (← game id).votes.queued do
      vote id
      settle
    empty id a
  let waiting ← group
  unless waiting.d.known == 1 && waiting.routeD == .attached && !waiting.eligible .d &&
      (← game last).count d == 1 && (← game (if last == a then b else a)).count d == 2 do
    throw (IO.userError "expected just one missing press")
  events a
  empty a d

  drain d last
  settle
  if last == b then
    vote b
    settle
  empty b a
  unless (← group).routeD == .closed && (← group).routeH == .closed do
    throw (IO.userError "waiting for a released machine")
  for id in [d, h] do
    for _ in (← game id).releases do release id
    empty a id
  for id in [a, d, h] do events id

/-- Delay B's reliable releases beyond the whole send window. The two
    survivors must keep playing after the other routes close. -/
def delayedRelease : Run Unit := do
  for id in [d, h] do
    act s!"lost:{a}:{id} lost:{id}:{a}"
    advance id 0
  for tick in [5:140] do
    for i in [a, b] do
      act s!"timer:{i}:{16*tick}"
      advance i (i+1)
      send i [if i == a then b else a]
  unless (← game a).confirmed == 139 && (← game b).confirmed == 140 do
    throw (IO.userError "stalled after release")
  events b
  release b
  release b
  events b

/-- B may have missed both plans. With no loss, delay D's final input
    instead, once on each survivor. -/
def planned (loss : Option Nat) (last : Nat) : Run Unit := do
  instruct d true
  instruct h
  let freezeAt := loss.map (max 2)
  for tick in [:5] do
    if freezeAt == some tick then recover loss.get!
    for i in (if loss.isSome then [d, h, b, a] else [d, h, a, b]) do
      if (i == d || i == h) && tick ≥ loss.getD 4 then continue
      advance i (i + 1 + 4*tick)
      if loss.isSome && (i == d || i == h) then broadcast i [b]
      else if i == a && freezeAt.any (tick < ·) && !(loss == some 3 && tick == 0) then
        broadcast i [] [last]
      else if loss.isNone && i == d && tick ≥ 1 then broadcast i [] [last]
      else if loss.isNone && i == a && tick > 0 then broadcast i [d]
      else broadcast i
    if loss.isNone && tick == 3 then overlap last
  for i in [a, b] do
    unless (← game i).confirmed ≥ 4 do throw (IO.userError "unconfirmed departure")
    inspect i
  unless (← game a).history.take 4 == (← game b).history.take 4 do
    throw (IO.userError "different confirmed histories")
  if loss.isNone then delayedRelease
  else for i in [a, b] do events i

def pendingKick (ticks : Nat) (late : Bool) : Run Unit := do
  instruct d
  for tick in [:ticks] do
    for i in [d, h, b, a] do
      if late && i == d && tick ≥ scheduled 0 then continue
      advance i (tick + 1)
      broadcast i [] (if late && i == a then [d] else [])
  unless (← game d).sampled == scheduled 0 do throw (IO.userError "wrong kick input count")

/-- The authority counts a vote only when it arrives. A voter can have
    every input from D before learning of D's departure. -/
def targetLast : Run Unit := do
  pendingKick 2 true
  vote b
  vote h
  settle
  empty d a
  let waiting ← group
  events a
  empty a d
  drain a d
  let informed ← group
  events a
  empty a d
  vote d
  let voted ← group
  unless waiting.moves.contains informed && informed.moves.contains voted &&
      !waiting.eligible .d && !informed.eligible .d && voted.eligible .d do
    throw (IO.userError "D must receive the instruction and vote before release")
  settle
  events a
  for i in [d, b, h] do
    release i
    events i

/-- B's vote arrives while A is recovering H. The aggregate voting search
    pauses new votes during recovery. This additional transition consumes
    an already queued vote; preparation cannot create it. -/
def voteDuringRecovery (lateKick : Bool) : Run Unit := do
  pendingKick 4 lateKick
  if !lateKick then vote d
  vote h
  settle
  unless (← game b).votes.queued == [d] do throw (IO.userError "missing B vote")
  if lateKick then popVote b
  let waiting ← group
  events a
  lose h
  prepare b h
  prepare d h
  let lost ← group
  unless waiting.moves.contains lost && !waiting.eligible .d && lost.recovering do
    throw (IO.userError "unexpected release before loss")
  if !lateKick then popVote b
  receiveVote b
  let voted ← group
  unless lost.survivors.steps.contains voted.survivors && voted.survivors.votedD &&
      !lost.survivors.votedD && !voted.eligible .d do throw (IO.userError "vote bypassed recovery")
  settle
  events a
  empty a d
  empty b a
  empty d a
  freeze [a, b, d]

  -- The recovery graph calls the lost stream D and the extra survivor H.
  -- Exchange those roles in both the initial state and every alignment.
  let node (g : Game) : Recovery.Node := { received := ⟨g.count h, g.count d⟩, confirmed := g.confirmed }
  let mut s := Recovery.initial (node (← game a)) (node (← game b)) (node (← game d))
  unless [s.a.confirmed, s.b.confirmed, s.holder.confirmed] == [4, 3, if lateKick then 0 else 3] do
    throw (IO.userError "wrong frozen confirmations")
  report b [h]
  deliverMessage d a s!"receipt:1:{h}:{s.holder.received.d}"
  s ← s.walk ["prepare B", "prepare H", "finish A", "finish B", "finish H", "report B"] h d
  if s.decision.isSome then throw (IO.userError "missing D's report")
  inspect a
  events a
  empty a b
  empty a d
  deliverMessage d a s!"frozen:1:{s.holder.confirmed}"
  s ← s.walk ["report H", "commit"] h d
  let some stop := s.decision | throw (IO.userError "missing recovery decision")
  install a [(h, stop)]
  let committed ← group
  unless voted.moves.contains committed && committed.eligible .d == !lateKick do
    throw (IO.userError "release must wait for both recovery and D's vote")
  settle
  events a
  inspect b
  inspect d

  commitMessage b stop
  s ← s.follow "install B" h d
  install b [(h, stop)]
  events b
  if s.installedH.isSome then throw (IO.userError "D installed B's message")
  let localEnd := scheduled 0
  unless s.holder.received.h ≥ cutoff (some localEnd) stop && s.holder.received.h < stop do
    throw (IO.userError "expected D's stream to end before H's cutoff")
  inspect d
  commitMessage d stop (some localEnd)
  s ← s.follow "install H" h d
  unless s.complete do throw (IO.userError "incomplete installation")
  install d [(h, stop)]
  events d

  if lateKick then
    empty d a
    empty a d
    drain a d
    let informed ← group
    advance d 5
    vote d
    unless committed.moves.contains informed && !informed.eligible .d && informed.moves.contains (← group) do
      throw (IO.userError "D must learn its kick and vote after installation")
    settle
    events a
  for i in [b, d] do
    release i
    events i
  advance d 5
  for i in [a, b] do advance i 5

/-- A worker submits a checksum per tick. The next advance publishes
    completed confirmations, retaining only the last 128 unsent reports. -/
def checksumTrace : Run Unit := do
  let mut reports := []
  for tick in [:133] do
    for i in [a, b] do
      if tick == 132 && i == b then break
      if i == b then reports := List.range' 1 (← game b).confirmed
      advance i 1
      broadcast i
  unless reports.length == 131 && (← game a).confirmed == 132 && (← game b).confirmed == 132 do
    throw (IO.userError "missing checksum backlog")
  for tick in reports.drop (reports.length - 128) do
    deliverMessage b a s!"checksum:{tick}:{b}"
    observe s!"events:{a}" s!"events:{tick}:{a}={a}:{b}={b},"
  empty b a

#print axioms stable

end Plan
