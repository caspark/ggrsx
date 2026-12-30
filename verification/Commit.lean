import Explore
open Admission (Steps explore)

namespace Admission

-- Immediately after commitment. A, B and C were playing. D can reach
-- two C records beyond A and B. A real direct receipt for the common
-- prefix preceded readiness. T=0 in coordinates relative to the
-- authority's first unseen assignment. There may already be a queued
-- ordinary assignment. One marker sets J=1, F=2. Counts exclude defaults.
inductive Slot where
  | empty | plain | marked | expired | announced
  deriving BEq, Hashable, Repr, Inhabited

inductive Guest where
  | c | d
  deriving BEq, Hashable, Repr, Inhabited

inductive Fault where
  | ok | waitMarker | dropDonor | skipGuest | omitDecision | revoke | waitSlot | eraseZero
  | timeout | undoUpload | sendAfterSeal | noticeOrigin | skipRepair | waitForDecision | skipUpload
  deriving BEq, Repr

structure State where
  slot : Slot := .empty
  admitted : Bool := false
  bKnows : Bool := false
  dKnows : Bool := false
  bSaw : Bool := false
  joined : Option Bool := none
  -- A marker already released to D can arrive after A loses its route.
  releasedToD : Bool := false
  dSent : Bool := false
  -- Direct receipts freeze independently at A's loss and B's Stop.
  aHas : Bool := false
  bHas : Bool := false
  uploaded : Bool := false
  -- A queues D's download behind all Stops already sent to B.
  ahead : Nat := 0
  repaired : Bool := false
  closed : Bool := false
  confirmed : Option Bool := none
  lost : List Guest := []
  stops : Nat := 0
  reports : Nat := 0
  dStep : Nat := 0
  -- Up to two C packets can reach D before its Stop, even after loss at A.
  -- The same state also represents a unique prefix accepted during preparation.
  accepted : Nat := 0
  held : Nat := 0
  timed : Bool := false
  copied : Nat := 0
  cReported : Bool := false
  deriving Repr, BEq, Hashable, Inhabited

def State.rank (s : State) := s.slot.ctorIdx + s.admitted.toNat + s.bKnows.toNat +
  s.dKnows.toNat + s.bSaw.toNat + s.aHas.toNat + s.joined.isSome.toNat +
  s.repaired.toNat + s.closed.toNat +
  s.dSent.toNat + s.bHas.toNat + s.accepted + s.timed.toNat + 3*s.lost.length + s.copied +
  s.confirmed.isSome.toNat + s.stops + s.reports + s.dStep + s.cReported.toNat

def State.live (s : State) (g : Guest) := !(s.lost.contains g)

def State.sealed (s : State) (g : Guest) := (s.lost.take s.stops).contains g

def State.reported (s : State) (g : Guest) := (s.lost.take s.reports).contains g

def State.done (s : State) (g : Guest) (fault : Fault) :=
  s.reported g && match g with
    | .c => !s.live .d || s.dStep == 3 || (fault == .skipGuest && !s.dSent)
    | .d => !s.live .c || s.cReported

def State.hostC (s : State) := s.copied

def State.hostD (s : State) := s.aHas || s.uploaded

def State.downloading (s : State) := s.done .d .ok && !s.closed && s.stops == s.ahead

def State.decided (s : State) := s.slot == .announced || s.slot == .expired

def State.lose (s : State) (g : Guest) :=
  if s.live g then { s with lost := s.lost ++ [g] } else s

-- B receives the commitment and both Stops in FIFO order. B's replies
-- share the reverse FIFO. A delivered B report includes its upload if
-- any. C holds zero D inputs. D's C upload is separate from its report.
def control (fault : Fault) (s : State) : Steps State := Id.run do
  let mut out := []
  if !s.bKnows then out := ("B.notice",{ s with bKnows := true }) :: out
  if !s.dKnows && s.live .d then out := ("D.notice",{ s with dKnows := true }) :: out
  if s.downloading then
    if s.hostD && !s.bHas && !s.repaired && fault != .skipRepair then
      if s.bSaw || fault != .waitForDecision then
        out := ("B.repairD",{s with repaired := true}) :: out
    else out := ("B.commitD",{s with closed := true}) :: out
  if s.bKnows && !s.downloading && s.stops < s.lost.length &&
      (fault != .waitSlot || s.decided) && (fault != .waitMarker || s.bSaw) then
    out := ("B.stop",{ s with stops := s.stops+1 }) :: out
  if s.reports < s.stops then
    let donate := s.lost[s.reports]? == some .d && s.bHas && !s.aHas && fault != .skipUpload
    let action := if donate then "B.uploadD+report" else "B.report"
    out := (action,{s with reports := s.reports+1, uploaded := s.uploaded || donate}) :: out
  if s.live .c && !s.live .d && !s.cReported then
    out := ("C.notice+stop+report",{ s with cReported := true }) :: out
  if s.live .d && !s.live .c && s.dKnows && s.dStep < 3 then
    if s.dStep == 0 then out := ("D.stop",{s with dStep := 1}) :: out
    else if s.copied < s.held && fault != .dropDonor then
      out := ("D.upload",{s with dStep := 2, copied := s.copied+1}) :: out
    else out := ("D.report",{s with dStep := 3}) :: out
  return out

def moves (fault : Fault) (s : State) : Steps State := Id.run do
  let mut out := control fault s
  if s.live .c then out := ("loseC",s.lose .c) :: out
  if s.live .d then
    let lost := s.lose .d
    out := ("loseD",if fault == .undoUpload then {lost with copied := 0} else lost) :: out
    if s.accepted < 2 && s.dStep == 0 then
      out := ("D.Cpacket",{s with accepted := s.accepted+1, held := s.held+1}) :: out
    if !s.timed && !s.dKnows && !s.dSent then
      out := ("D.timeout",{s with timed := true, held := if fault == .timeout then 0 else s.held}) :: out
  if !s.admitted then out := ("A.admitted",{ s with admitted := true }) :: out
  match s.slot with
  | .empty =>
    if !s.admitted then out := ("ordinary",{ s with slot := .plain }) :: out
    else if fault == .revoke && !s.live .d then out := ("retract",{ s with slot := .plain }) :: out
    else out := ("pad+mark",{ s with slot := .marked }) :: out
  | .plain => out := ("observeExpiry",{ (s.lose .d) with slot := .expired }) :: out
  | .marked =>
    out := ("observeMark",{s with slot := .announced, releasedToD := s.live .d || fault == .sendAfterSeal}) :: out
  | .announced =>
    if !s.dSent && s.releasedToD then
      out := ("D.receivesMark+replays+sends",{ s with dSent := true }) :: out
  | .expired => pure ()
  if s.decided && !s.bSaw then out := ("B.authorityPacket",{ s with bSaw := true }) :: out
  -- A installed the origin when it released the marker. For original B,
  -- neither Arm nor Won installs it. Stop supplies context only for repair.
  if s.dSent && !s.aHas && s.live .d then
    out := ("A.Dpacket",{s with aHas := true}) :: out
  if s.dSent && !s.bHas && !s.sealed .d && (s.bSaw || (fault == .noticeOrigin && s.bKnows)) then
    out := ("B.Dpacket",{ s with bHas := true }) :: out
  if s.bSaw && s.confirmed.isNone then
    let joined := s.slot == .announced && (fault != .omitDecision || s.bKnows)
    out := ("B.confirm",{ s with confirmed := some joined }) :: out
  if let some activated := s.confirmed then
    if s.joined.isNone then
      let absent := fault == .eraseZero && s.done .d fault && !s.hostD
      out := ("B.atJ",{ s with joined := some (activated && !absent) }) :: out
  return out.map fun (action,t) =>
    if !s.done .d .ok && t.done .d .ok then (action,{t with ahead := t.lost.length})
    else (action,t)

-- A pending recovery must always have a service step even when ALL
-- simulations, gameplay datagrams and new loss detections stop. Apply
-- this to every reachable state, not just a selected final schedule.
def problem (fault : Fault) (s t : State) : Option String := Id.run do
  if s.slot == .empty && s.admitted && t.slot == .plain then return some "retracted"
  if t.confirmed.any (· != (t.slot == .announced)) then return some "bad confirmation"
  if t.joined.any (· != (t.slot == .announced)) then return some "lost defaults"
  if t.dSent && (!t.releasedToD || t.slot != .announced) then return some "input without origin"
  if !s.live .d && !s.releasedToD && t.releasedToD then return some "marker after seal"
  if t.slot == .expired && (t.live .d || t.bHas) then return some "expiry"
  if t.bHas && !t.bSaw then return some "gameplay before marker"
  if (!s.live .d && t.aHas != s.aHas) || (s.sealed .d && t.bHas != s.bHas) then
    return some "late acceptance"
  if t.repaired && (!t.aHas || t.bHas || !t.sealed .d || !t.done .d fault) then
    return some "invalid download"
  if t.closed && (!t.done .d fault || (t.bHas || t.repaired) != t.hostD) then
    return some "incomplete download"
  if t.dStep == 3 && t.hostC != t.accepted then return some "forgot accepted C"
  if s.hostC > t.hostC || t.hostC > t.accepted then return some "lost upload"
  if t.done .c fault && t.live .d && (t.hostC != t.accepted || t.dStep != 3) then return some "missed donor"
  if t.done .d fault && (t.aHas || t.bHas) != t.hostD then return some "missed D"
  if s.done .c fault && (!t.done .c fault || s.hostC != t.hostC) then return some "revised C"
  if s.done .d fault && (!t.done .d fault || s.hostD != t.hostD) then return some "revised D"
  let recovering := t.lost.any (fun g => !t.done g fault) || (!t.live .d && !t.closed)
  if recovering && (control fault t).isEmpty then
    return some "frozen wait"
  -- Healthy extensions must not rely on another detected loss to move.
  let owed := !t.decided || t.confirmed.isNone || t.joined.isNone ||
    (t.live .d && (!t.dSent || !t.bHas || !t.aHas)) || recovering
  if owed && !(moves fault t).any (fun edge => edge.1 != "loseC" && edge.1 != "loseD") then
    return some "no healthy service"
  return none

def run : IO Unit := do
  explore "commit" ({} : State) (moves .ok) State.rank (problem .ok) [
    ("C recovered before RB or marker",fun s => !s.admitted && s.slot == .empty && s.live .d && s.done .c .ok),
    ("partial upload retained",fun s => s.accepted == 2 && s.hostC == 1 && s.done .c .ok && s.done .d .ok),
    ("timeout and full upload",fun s => s.timed && s.hostC == 2 && s.done .c .ok && s.live .d && !s.decided),
    ("loss between upload and report",fun s => s.dStep == 2 && s.done .c .ok && s.done .d .ok),
    ("loss before upload",fun s => s.accepted > 0 && s.dStep == 1 && s.done .c .ok && s.done .d .ok),
    ("no missing suffix",fun s => s.accepted == 0 && s.live .d && s.done .c .ok),
    ("D recovered before RB",fun s => !s.admitted && s.slot == .empty && s.done .d .ok),
    ("D recovered with C alive",fun s => s.done .d .ok && s.live .c && s.slot == .empty),
    ("zero still joins",fun s => s.done .d .ok && !s.hostD && s.joined == some true),
    ("repair and Commit before marker",fun s => s.aHas && !s.bSaw && s.repaired && s.closed),
    ("B donates after marker",fun s => !s.aHas && s.bHas && s.bSaw && s.closed && s.hostD),
    ("expiry while C upload",fun s => s.slot == .expired && s.dStep == 2 && s.done .c .ok),
    ("two Stops before reports",fun s => s.stops == 2 && s.reports == 0),
    ("confirmed before notice",fun s => !s.bKnows && s.confirmed == some true),
    ("D sent before notice",fun s => !s.dKnows && s.dSent),
    ("lost with marker in flight",fun s => !s.live .d && !s.dSent && s.releasedToD && !s.sealed .d),
    ("expiry before RB",fun s => !s.admitted && s.slot == .expired && s.done .d .ok)]
  for (f,err) in [(Fault.waitSlot,"frozen wait"),(.waitMarker,"frozen wait"),(.skipGuest,"missed donor"),
      (.dropDonor,"forgot accepted C"),(.omitDecision,"bad confirmation"),(.revoke,"retracted"),
      (.timeout,"forgot accepted C"),(.undoUpload,"lost upload"),(.eraseZero,"lost defaults"),
      (.sendAfterSeal,"marker after seal"),(.noticeOrigin,"gameplay before marker"),
      (.skipRepair,"incomplete download"),(.waitForDecision,"frozen wait"),(.skipUpload,"missed D")] do
    explore (reprStr f) ({} : State) (moves f) State.rank (problem f) [] (some err)

end Admission

namespace Preparation

-- C has one record only D may have seen. A and B have zero. If A
-- starts removing C before D commits, only B reports. One cancellation
-- and immediate retry use different incarnations. A Ready in flight
-- snapshots BOTH the candidate and the authority roster revision.
structure State where
  incarnation : Nat := 4
  removal : Nat := 0
  ordinary : Bool := false
  speculative : Bool := false
  rebased : Bool := false
  flight : Option (Nat × Nat) := none
  consumed : Nat := 0
  committed : Bool := false
  deriving BEq, Hashable, Inhabited, Repr

def State.rank (s : State) := 10*s.incarnation + s.removal + s.ordinary.toNat +
  s.speculative.toNat + 2*s.rebased.toNat + s.flight.isSome.toNat + 2*s.consumed + s.committed.toNat

inductive Fault where
  | ok | oldReady | staleRevision | keepTail | waitCandidate
  deriving BEq, Repr

def moves (fault : Fault) (s : State) : Steps State := Id.run do
  if s.committed then return []
  let mut out := []
  if !s.ordinary then out := ("ordinary",{ s with ordinary := true }) :: out
  if s.incarnation == 4 then
    out := ("cancel4+retry5",{ s with incarnation := 5, speculative := false, rebased := false }) :: out
  if s.removal == 0 then out := ("loseC",{ s with removal := 1 }) :: out
  if s.removal == 1 && (fault != .waitCandidate || !s.speculative) then
    out := ("B.report0",{ s with removal := 2 }) :: out
  if !s.speculative && s.removal == 0 then out := ("C.packet",{ s with speculative := true }) :: out
  if s.removal == 2 && !s.rebased then
    out := ("discard+Cend0",{ s with rebased := true, speculative := fault == .keepTail && s.speculative }) :: out
  if let some (i,v) := s.flight then
    let accept := (i == s.incarnation || fault == .oldReady) && s.removal != 1 &&
      (v == s.removal || fault == .staleRevision)
    let t := { s with committed := accept, flight := none, consumed := s.consumed+1 }
    out := (if accept then "commit" else "reject",t) :: out
  else if s.removal == 0 || s.rebased then
    out := ("ready",{ s with flight := some (s.incarnation,s.removal) }) :: out
  return out

def problem (f : Fault) (s t : State) : Option String := Id.run do
  if t.committed && s.flight.any (·.1 != t.incarnation) then return some "wrong attempt"
  if t.committed && s.flight.any (·.2 != t.removal) then return some "old revision"
  if t.committed && t.removal == 2 && (!t.rebased || t.speculative) then return some "extended C"
  if !t.committed then
    let enabled := moves f t
    if t.removal == 1 && !enabled.any (·.1 == "B.report0") then return some "candidate blocked removal"
    if !t.ordinary && !enabled.any (·.1 == "ordinary") then return some "ordinary blocked"
    if !enabled.any (fun m => m.1 != "cancel4+retry5" && m.1 != "loseC") then
      return some "stuck preparation"
  return none

def run : IO Unit := do
  explore "preparation" ({} : State) (moves .ok) State.rank (problem .ok) [
    ("new attempt and revision",fun s => s.committed && s.consumed == 3),
    ("C decided while D unaware",fun s => s.removal == 2 && s.speculative && !s.rebased),
    ("handoff to commitment",fun s => s.committed && s.removal == 0 && s.speculative)]
  for (f,err) in [(Fault.oldReady,"wrong attempt"),(.staleRevision,"old revision"),
      (.keepTail,"extended C"),(.waitCandidate,"candidate blocked removal")] do
    explore (reprStr f) ({} : State) (moves f) State.rank (problem f) [] (some err)

end Preparation

-- Force the unusual ordering rather than relying on the first BFS path
-- to a state that also has a conventional explanation.
def Admission.lateDecision : IO Unit := do
  let mut s : Admission.State := {}
  let path := ["loseD","B.notice","B.stop","B.report","C.notice+stop+report",
    "A.admitted","pad+mark","observeMark","B.authorityPacket","B.confirm","B.atJ"]
  for a in path do
    let some (_,t) := (Admission.moves .ok s).find? (·.1 == a) | throw <| IO.userError a
    if a == "A.admitted" && !s.done .d .ok then throw <| IO.userError "unfinished removal"
    s := t
  unless s.joined == some true && !s.hostD do throw <| IO.userError "missing guaranteed prefix"
  IO.println s!"late decision: {path}"
