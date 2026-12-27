import Trace


/- A is the authority. B stays connected. H can disappear while the three
   of them are recovering D's inputs. We count consecutive actual inputs,
   never predictions. Only D and H can leave in this search. -/
namespace Recovery

structure Prefix where
  d : Nat := 0
  h : Nat := 0
  deriving BEq, Hashable, Inhabited, Repr

structure Node where
  received : Prefix
  /-- The exclusive confirmation boundary after the issued batch runs. -/
  confirmed : Nat
  busy : Bool := true
  prepared : Bool := false
  reported : Bool := false
  deriving BEq, Hashable, Inhabited, Repr

def Node.reset (n : Node) : Node := { n with prepared := false, reported := false }

def Node.ready (n : Node) := n.prepared && !n.busy

inductive Round where
  | first  -- D left.
  | both   -- H left before the decision about D.
  | later  -- D's decision is final. H now needs a separate decision.
  deriving BEq, Hashable, Inhabited, Repr

structure State where
  a : Node
  b : Node
  holder : Node
  round : Round := .first
  /-- H can leave after the authority commits but before B gets the news. -/
  gone : Bool := false
  /-- The authority has committed this round, but delivery can lag. -/
  decision : Option Nat := none
  installedB : Option Nat := none
  installedH : Option Nat := none
  /-- The previous decision still applies if the new departure takes effect earlier. -/
  prior : Option Nat := none
  stopped : Bool := false
  deriving BEq, Hashable, Inhabited, Repr

namespace State

def target (s : State) : Nat :=
  max (max s.a.confirmed s.b.confirmed) (if s.round == .first then s.holder.confirmed else 0)

def complete (s : State) :=
  s.installedB.isSome && (s.installedH.isSome || s.gone)

def reports (s : State) :=
  s.a.ready && s.b.reported && (s.gone || s.holder.reported)

def hasData (s : State) (p : Prefix) (stop : Nat) :=
  (s.round == .later || p.d ≥ stop) && (s.round == .first || p.h ≥ stop)

/-- An earlier decision cannot be revoked when another survivor leaves. -/
def dCut (s : State) := s.prior.orElse fun _ => s.decision

def valid (s : State) : Bool := Id.run do
  if s.b.reported && !s.b.ready || s.holder.reported && !s.holder.ready then return false
  if s.installedB.isSome && s.installedB != s.decision then return false
  if s.installedH.isSome && s.installedH != s.decision then return false
  if let some n := s.prior then
    if s.a.received.d < n || s.b.received.d < n then return false
  if let some n := s.decision then
    if !s.a.ready || !s.b.reported || (s.round == .first && !s.holder.reported) then return false
    let voters := if s.round == .first then [s.a, s.b, s.holder] else [s.a, s.b]
    if !voters.any (·.confirmed == n) || voters.any (·.confirmed > n) then return false
    for (node, installed) in [(s.a, true), (s.b, s.installedB.isSome), (s.holder, s.installedH.isSome)] do
      if installed && s.round != .later && node.received.d < n then return false
      if installed && s.round != .first && node.received.h < n then return false
  return true

/-- One tick's worth of repair data, only from a donor with the full suffix.
    The holder of the largest confirmation need not be the authority. -/
def chunks (s : State) (toNode : Node) (fromNodes : List Node) (stop : Nat) : List (String × Node) := Id.run do
  let mut result := []
  let p := toNode.received
  if s.round != .later && p.d < stop && fromNodes.any (·.received.d ≥ stop) then
    result := ("D", { toNode with received.d := p.d + 1 }) :: result
  if s.round != .first && p.h < stop && fromNodes.any (·.received.h ≥ stop) then
    result := ("H", { toNode with received.h := p.h + 1 }) :: result
  return result

def prepare (n : Node) : List (String × Node) := Id.run do
  let mut moves := []
  if n.busy then moves := ("finish", { n with busy := false }) :: moves
  if !n.prepared then moves := ("prepare", { n with prepared := true }) :: moves
  if n.ready && !n.reported then moves := ("report", { n with reported := true }) :: moves
  return moves

inductive Reply where
  | report
  | data (received : Prefix)

/-- Delivery of a report or repair record to A. If H disappears, an old report or record may be
    ahead of B's new report on the same reliable connection. -/
def receive (s : State) (round : Round) (message : Reply) : State :=
  if round != s.round then s
  else match message with
    | .report => { s with b.reported := true }
    | .data p => { s with a.received := p }

def moves (s : State) : List (String × State) := Id.run do
  if s.stopped then return []

  -- Finishing the last report or upload commits synchronously. This
  -- internal edge admits no intervening connection loss or delivery.
  if s.decision.isNone && s.reports && s.hasData s.a.received s.target then
    return [("commit", { s with decision := some s.target })]

  let mut result := [("authority lost", { s with stopped := true })]

  if !s.gone then
    if s.decision.isNone then
      result := ("restart", { s with gone := true, round := .both, b := s.b.reset }) :: result
    else result := ("lose H", { s with gone := true }) :: result

  if let some n := s.decision then
    if s.installedB.isNone then
      for (id, b) in s.chunks s.b [s.a] n do
        result := ("repair B:" ++ id, { s with b }) :: result
      if s.hasData s.b.received n then
        result := ("install B", { s with installedB := some n }) :: result
    if !s.gone && s.installedH.isNone then
      for (id, holder) in s.chunks s.holder [s.a] n do
        result := ("repair H:" ++ id, { s with holder }) :: result
      if s.hasData s.holder.received n then
        result := ("install H", { s with installedH := some n }) :: result
    if s.round == .first && s.gone && s.installedB.isSome then
      let next := { s with
        round := .later, prior := some n, b := s.b.reset
        installedB := none, installedH := none, decision := none }
      result := ("next", next) :: result
    return result

  if s.a.busy then result := ("finish A", { s with a.busy := false }) :: result
  for (action, b) in prepare s.b do
    let next := if b.reported then s.receive s.round .report else { s with b }
    result := (action ++ " B", next) :: result
  if !s.gone then
    for (action, holder) in prepare s.holder do
      result := (action ++ " H", { s with holder }) :: result

  if s.reports then
    let sources := if s.gone then [s.b] else [s.b, s.holder]
    for (id, a) in s.chunks s.a sources s.target do
      result := ("fetch " ++ id, s.receive s.round (.data a.received)) :: result
  return result

/-- In a finite graph a strict increase on every edge rules out cycles.
    Only a new recovery round can reset reports and installation flags. -/
def rank (s : State) :=
  let stage := match s.round with | .first => 0 | .both => 1 | .later => 2
  let flags := [s.gone, s.decision.isSome, s.installedB.isSome, s.installedH.isSome, !s.a.busy,
    !s.b.busy, !s.holder.busy, s.b.prepared, s.holder.prepared, s.b.reported, s.holder.reported]
  let total := [s.a, s.b, s.holder].foldl (fun sum n => sum + n.received.d + n.received.h) 0
  [s.stopped.toNat, stage, (flags.filter id).length, total]

end State

def initial (a b h : Node) : State := { a := { a with prepared := true }, b, holder := h }

def exploreRecovery : IO Unit := do
  let mut seen : Std.HashSet State := {}
  let mut queue := #[]
  for i in [:3] do
    for j in [:3] do
      for k in [:3] do
        for extra in [false, true] do
          let member (n : Nat) : Node := ⟨⟨n + extra.toNat, n⟩, n, true, false, false⟩
          let s := initial (member i) (member j) { member k with received.h := 2 }
          queue := queue.push (s, s!"{i}/{j}/{k}/{extra}")
          seen := seen.insert s

  -- A has more of H's inputs; B has more of D's. If both disappear
  -- before commitment we still need both streams up to the same cutoff.
  let split := initial ⟨⟨1, 3⟩, 1, true, true, false⟩ ⟨⟨3, 2⟩, 2, true, false, false⟩
    ⟨⟨2, 3⟩, 1, true, false, false⟩
  queue := queue.push (split, "crossed prefixes")
  seen := seen.insert split

  -- Decisions need not be in effective tick order. H alone confirmed
  -- D's input 4, and A and B may still be waiting for H's input 3.
  let reversed := initial ⟨⟨2, 3⟩, 2, true, true, false⟩ ⟨⟨3, 3⟩, 3, true, false, false⟩
    ⟨⟨5, 5⟩, 5, true, false, false⟩
  queue := queue.push (reversed, "5 then 3")
  seen := seen.insert reversed

  let mut cursor := 0
  let mut edges := 0
  let mut examples : Std.HashMap String String := {}
  while cursor < queue.size do
    let (s, path) := queue[cursor]!
    cursor := cursor + 1
    if !s.valid then throw (IO.userError s!"unsafe recovery: {path}")
    -- An old response can arrive before a replacement report on B's FIFO.
    if s.round == .first && s.decision.isNone && s.b.ready then
      let revised := { s with gone := true, round := .both, b := s.b.reset }
      if !s.b.reported && revised.receive .first .report != revised then
        throw (IO.userError s!"accepted an obsolete report: {path}")
      if s.reports then
        for (_, a) in s.chunks s.a [s.b] s.target do
          if revised.receive .first (.data a.received) != revised then
            throw (IO.userError s!"accepted an obsolete record: {path}")

    let mut progress := false
    for (label, next) in s.moves do
      let trace := path ++ "; " ++ label
      unless compare s.rank next.rank == .lt do throw (IO.userError s!"possible cycle: {trace}")
      if s.dCut.isSome && s.dCut != next.dCut then throw (IO.userError s!"revoked D: {trace}")
      if !next.stopped && next.gone == s.gone then progress := true
      edges := edges + 1
      if !seen.contains next then
        queue := queue.push (next, trace)
        seen := seen.insert next
      for (name, reached) in [
          ("lose donor during upload", label == "restart" && s.reports &&
            s.a.received.d < s.target && s.target > s.b.received.d && path.contains "fetch D"),
          ("lose donor during download", label == "lose H" && s.installedB.isNone &&
            s.target > s.b.received.d && path.contains "fetch D" && path.contains "repair B:D"),
          ("earlier second cutoff", next.prior == some 5 && next.decision == some 3 && next.installedB.isSome),
          ("authority loss during repair", next.stopped && s.installedB.isNone && path.contains "repair B:D"),
          ("prepare while busy", label == "prepare B" && s.b.busy),
          ("repair both streams", next.installedB.isSome && path.contains "repair B:H" && path.contains "repair B:D")] do
        if reached then examples := examples.insertIfNew name trace
    if !s.stopped && (!s.complete || (s.round == .first && s.gone)) && !progress then
      throw (IO.userError s!"recovery cannot finish: {path}")
  IO.println s!"{seen.size} recovery states, {edges} transitions"
  for (name, trace) in examples.toList do IO.println s!"{name}: {trace}"
  unless examples.size == 6 && seen.size == 15539 && edges == 24515 do
    throw (IO.userError "incomplete recovery search")

  IO.println "Checked all recovery edges and six witnesses"

open Trace

private def a := 0
private def b := 1
private def h := 2
private def d := 3

/-- The graph calls the lost stream D and the extra survivor H. In the
    kick game they exchange roles. Compare even speculative input counts,
    including those no longer needed after a restart or commitment. -/
def State.align (s : State) (lost holder : Nat) : Run Unit := do
  for (id, node) in [(Recovery.a, s.a), (Recovery.b, s.b), (holder, s.holder)] do
    let g ← game id
    unless node.received == (⟨g.count lost, g.count holder⟩ : Prefix) &&
        node.confirmed == g.confirmed do
      throw (IO.userError s!"recovery prefixes disagree for {id}: {repr node}")

def State.follow (s : State) (action : String) (lost := d) (holder := h) : Run State := do
  let some (_, next) := s.moves.find? (·.1 == action) | throw (IO.userError s!"invalid step: {action}")
  unless next.valid do throw (IO.userError s!"invalid state after {action}")
  next.align lost holder
  return next

/-- Enter the recovery graph with the receipts and issued confirmations
    from the preceding button game, including any predictions. -/
def snapshot : Run State := do
  let node (g : Game) : Node := { received := ⟨g.count d, g.count h⟩, confirmed := g.confirmed }
  for i in [a, b, h] do inspect i
  return initial (node (← game a)) (node (← game b)) (node (← game h))

def State.walk (s : State) (actions : List String) (lost := d) (holder := h) : Run State :=
  actions.foldlM (fun v action => v.follow action lost holder) s

def State.applyDecision (s : State) (i : Nat) : Run Unit := do
  let some stop := (if i == Recovery.a then s.decision else s.installedB)
    | throw (IO.userError "missing commitment")
  let losses := match s.round with
    | .first => [d]
    | .both => [h, d]
    | .later => [h]
  s.align d h
  install i (losses.map (·, stop))
  events i

/-- A new round overtakes a reply the transport already accepted. -/
def lateReply (data : Bool) : Run Unit := do
  for i in [a, d, h, b] do
    advance i 1
    if i == d then send d (if data then [b] else []) else broadcast i
  let mut s ← snapshot
  lose d
  prepare b d
  freeze [b, a]
  s ← s.walk ["prepare B", "finish B", "finish A"]
  let mut reply := State.Reply.report
  if data then
    prepare h d
    freeze [h]
    report b [d]
    report h [d]
    s ← s.walk ["prepare H", "finish H", "report B", "report H"]
    fetch b d s.target
    reply := .data { s.a.received with d := s.a.received.d + 1 }

  if data then takeMessage b a s!"data:1:{d}:{s.a.received.d}"
  else
    takeMessage b a s!"receipt:1:{d}:{s.b.received.d}"
    takeMessage b a s!"frozen:1:{s.b.confirmed}"
  empty b a
  lose h
  s ← s.follow "restart"
  prepare b h
  freeze [a, b]
  s ← s.follow "prepare B"
  if !data then
    -- The old receipt alone cannot complete a report. Treat it as a
    -- stutter, then check both replacement receipts on the new FIFO.
    act s!"receive:{b}:{a}"
    inspect a
    events a
  act s!"receive:{b}:{a}"
  if s.b.reported || s.receive .first reply != s then throw (IO.userError "accepted a stale reply")
  inspect a
  events a

  report b [h, d]
  empty b a
  s ← s.follow "report B"
  if data then
    fetch b d s.target
    repair b a d
    s ← s.follow "fetch D"
  s ← s.follow "commit"
  s.applyDecision a
  commitMessage b s.decision.get!
  s ← s.follow "install B"
  s.applyDecision b
  for i in [a, b] do advance i 1

/-- One message per missing stream, in client order. The first cannot
    trigger commitment on upload or installation on download. -/
def twoStreams (authorityBehind : Bool) : Run Unit := do
  let (behind, donor) := if authorityBehind then (a, b) else (b, a)
  for i in [behind, d, h, donor] do
    advance i (i+1)
    send i [if i == donor then behind else donor]
  let mut s ← snapshot
  unless (← game donor).confirmed == 1 && (← game behind).confirmed == 0 do
    throw (IO.userError "expected exactly one donor")
  lose d
  lose h
  s ← s.follow "restart"
  prepare b d
  prepare b h
  freeze [a, b]
  report b [h, d]
  s ← s.walk ["prepare B", "finish A", "finish B", "report B"]
  if authorityBehind then
    for source in [h, d] do fetch b source s.target
  else
    s ← s.follow "commit"
    s.applyDecision a

  for (id, name) in [(h, "H"), (d, "D")] do
    repair donor behind id
    s ← s.follow ((if authorityBehind then "fetch " else "repair B:") ++ name)
    if id == h && (if authorityBehind then s.decision else s.installedB).isSome then
      throw (IO.userError "resumed after just one stream")
    if id == d && authorityBehind then
      s ← s.follow "commit"
      s.applyDecision a
    inspect behind
  inspect a
  inspect b
  commitMessage b s.decision.get!
  s ← s.follow "install B"
  s.applyDecision b
  for i in [a, b] do advance i (i+1)

/-- H alone confirms two D presses. B reports first and may have one
    press. Lose H on either side of its final upload. -/
def interruption (afterCommit competing : Bool) (probeClosed := false) : Run Unit := do
  for tick in [:2] do
    for i in [a, b, d, h] do
      advance i (if i == d then 2*tick+1 else 1)
      if i == d then send i (if competing && tick == 0 then [h, b] else [h])
      else broadcast i
  let mut s ← snapshot
  unless [s.a.confirmed, s.b.confirmed, s.holder.confirmed] == [0, competing.toNat, 2] do
    throw (IO.userError "unexpected donor confirmations")
  lose d
  prepare b d
  prepare h d
  freeze [a, b, h]
  report b [d]
  report h [d]
  s ← s.walk ["prepare B", "prepare H", "finish A", "finish B", "finish H", "report B", "report H"]
  unless s.b.received.d < s.target do throw (IO.userError "expected one complete donor")
  fetch h d s.target
  repair h a d
  s ← s.follow "fetch D"
  inspect a
  inspect b
  takeMessage h a s!"data:1:{d}:{s.a.received.d}"
  if afterCommit then
    act s!"receive:{h}:{a}"
    accept a d ((← game a).count d + 1)
    s ← s.walk ["fetch D", "commit"]
    s.applyDecision a
    inspect b
    if !competing then
      repair a b d
      s ← s.follow "repair B:D"
      inspect a
      inspect b

  lose h
  if afterCommit then s ← s.follow "lose H"
  else
    s ← s.follow "restart"
    -- Legal runs discard the final upload at EOF. The separate defensive
    -- probe checks that even misrouted late bytes cannot change the round.
    if probeClosed then act s!"receive:{h}:{a}"
  inspect a
  inspect b
  if afterCommit then
    repair a b d
    s ← s.follow "repair B:D"
    inspect a
    inspect b
    commitMessage b s.decision.get!
    s ← s.follow "install B"
    s.applyDecision b
    inspect a
    s ← s.follow "next"

  prepare b h
  freeze [a, b]
  report b (if afterCommit then [h] else [h, d])
  empty b a
  s ← s.walk ["prepare B", "report B", "commit"]
  s.applyDecision a
  commitMessage b s.decision.get!
  s ← s.follow "install B"
  s.applyDecision b
  for i in [a, b] do
    inspect i
    advance i 1

end Recovery
