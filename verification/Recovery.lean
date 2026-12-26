import Std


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

def State.follow (s : State) (action : String) : IO State := do
  let some (_, next) := s.moves.find? (·.1 == action) | throw (IO.userError s!"invalid step: {action}")
  unless next.valid do throw (IO.userError s!"invalid state after {action}")
  return next

/-- B's transport already accepted a reply when the authority lost H.
    That reply arrives before the replacement report on B's FIFO. -/
def lateReply (data : Bool) : IO String := do
  let a : Node := { received := ⟨0, 1⟩, confirmed := 0 }
  let b : Node := { received := ⟨data.toNat, 1⟩, confirmed := data.toNat }
  let mut s := initial a b a
  for action in ["prepare B", "finish B", "finish A"] do s ← s.follow action
  let mut reply := State.Reply.report
  if data then
    for action in ["report B", "prepare H", "finish H", "report H"] do s ← s.follow action
    let upload ← s.follow "fetch D"
    reply := .data upload.a.received

  for action in ["restart", "prepare B"] do s ← s.follow action
  let delivered := s.receive .first reply
  if delivered != s then throw (IO.userError "accepted a stale reply")
  s ← delivered.follow "report B"
  if data then s ← s.follow "fetch D"
  s ← s.follow "commit"
  s ← s.follow "install B"
  let some n := s.installedB | throw (IO.userError "missing replacement commit")
  return s!"{delivered.a.received.d}:{n}"

/-- The lagging survivor needs both streams. The first upload cannot
    trigger a commit, and the first download cannot trigger installation. -/
def twoStreams (authorityBehind : Bool) : IO String := do
  let behind : Node := { received := ⟨0, 0⟩, confirmed := 0 }
  let donor : Node := { received := ⟨1, 1⟩, confirmed := 1 }
  let (a, b) := if authorityBehind then (behind, donor) else (donor, behind)
  let mut s := initial a b behind
  for action in ["restart", "prepare B", "finish B", "finish A", "report B"] do
    s ← s.follow action

  if !authorityBehind then s ← s.follow "commit"
  let known (state : State) :=
    let p := if authorityBehind then state.a.received else state.b.received
    min p.d p.h
  s ← s.follow (if authorityBehind then "fetch D" else "repair B:D")
  let first := known s
  s ← s.follow (if authorityBehind then "fetch H" else "repair B:H")
  if authorityBehind then s ← s.follow "commit"
  s ← s.follow "install B"
  let some n := s.installedB | throw (IO.userError "missing joint decision")
  return s!"{first}:{known s}:{n}"

/-- H alone confirms two D presses. Compare the authority's and B's
    visible input boundaries during transfer, then both departure ticks. -/
def interruption (afterCommit competing : Bool) : IO String := do
  let survivor : Node := { received := ⟨0, 2⟩, confirmed := 0 }
  let b : Node := { received := ⟨competing.toNat, 2⟩, confirmed := competing.toNat }
  let mut s := initial survivor b { received := ⟨2, 2⟩, confirmed := 2 }
  let mut script := ["prepare B", "prepare H", "finish A", "finish B", "report B",
    "finish H", "report H", "fetch D"]
  if afterCommit then
    script := script ++ ["fetch D", "commit"]
    if !competing then script := script ++ ["repair B:D"]
    script := script ++ ["lose H", "repair B:D", "install B", "next"]
  else script := script ++ ["restart"]
  script := script ++ ["prepare B", "report B", "commit", "install B"]

  let mut observations := []
  for action in script do
    s ← s.follow action
    if ["fetch D", "repair B:D", "restart", "lose H", "install B"].contains action then
      let a := if s.dCut.isSome then 2 else s.a.received.d
      let b := if s.installedB.isSome || s.prior.isSome then 2 else s.b.received.d
      observations := s!"{a}{b}" :: observations
  let some d := s.dCut | throw (IO.userError "missing D cutoff")
  let some h := s.installedB | throw (IO.userError "missing H cutoff")
  return String.intercalate "," (observations.reverse ++ [s!"{d}{h}"])

end Recovery
