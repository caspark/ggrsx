import Returning
import Explore
open Admission (Steps explore)

/- A has committed D, queued Won to B and then lost D before releasing
   any marker. Stop therefore uses *count* zero. A may still assign a
   marker or see the unmarked deadline. Deliver the reliable messages in
   link order only. The UDP leg can pass any of them. -/
namespace Zero

inductive Action where
  | release | packet | won | stop | report | receive | commit | absent
  deriving BEq, Repr, Inhabited

structure State where
  control : Nat := 0
  released : Bool := false
  packet : Bool := false
  absent : Bool := false
  -- FIFO order when both decisions are pending on A→B.
  absentFirst : Bool := false
  -- What the survivor saved for converting a count to an absolute end.
  origin : Option Nat := none
  pending : Bool := false
  ends : List Nat := []
  deriving BEq, Repr, Hashable, Inhabited

def State.rank (s : State) := s.control+s.released.toNat+s.packet.toNat+s.absent.toNat

inductive Fault where
  | ok | requireUnknown | publishZero | erase | waitMarker
  deriving BEq, Repr

def next (expiry : Bool) (first : Nat) (f : Fault) (s : State) : List (Action × State) := Id.run do
  let mut out := []
  if !s.released then
    out := (.release,{s with released := true, absentFirst := expiry && s.control < 4}) :: out
  if s.released && !s.packet then
    let origin := if expiry then none else some first
    out := (.packet,{s with packet := true, origin}) :: out
  if expiry && s.released && !s.absent && s.control ≥ 2 && (s.absentFirst || s.control == 5) then
    out := (.absent,{s with absent := true}) :: out
  match s.control with
  | 0 => out := (.won,{s with control := 1}) :: out
  | 1 =>
    if (f != .requireUnknown || s.origin.isNone) && (f != .waitMarker || s.packet) then
      out := (.stop,{s with control := 2, pending := true, origin := if f == .erase then none else s.origin}) :: out
  | 2 => out := (.report,{s with control := 3}) :: out
  | 3 => out := (.receive,{s with control := 4}) :: out
  | 4 =>
    if !s.absentFirst || s.absent then
      out := (.commit,{s with control := 5, ends := if f == .publishZero then [0] else []}) :: out
  | _ => pure ()
  return out.map fun (a,t) =>
    if t.pending && t.control == 5 && (t.origin.isSome || t.absent) then
      (a,{t with pending := false, ends := t.ends ++ t.origin.toList})
    else (a,t)

def State.done (s : State) (expiry : Bool) := s.control == 5 && s.packet && (!expiry || s.absent)

def check (expiry : Bool) (first : Nat) (f : Fault) (_ t : State) : Option String := Id.run do
  let expected := if !expiry && t.control == 5 && t.packet then [first] else []
  if t.ends != expected then return some "wrong published end"
  if t.done expiry && t.pending then return some "unresolved closure"
  if t.control < 5 && !(next expiry first f t).any (fun m => m.1 != .release && m.1 != .packet) then
    return some "frozen recovery"
  if !t.done expiry && (next expiry first f t).isEmpty then return some "blocked slot"
  return none

def graph (expiry : Bool) (f : Fault) (s : State) : Steps State :=
  (next expiry 3 f s).map fun (a,t) => (reprStr a,t)

def run : IO Unit := do
  for expiry in [false,true] do
    explore s!"zero expiry={expiry}" ({} : State) (graph expiry .ok) State.rank (check expiry 3 .ok) [
      ("count committed while frozen",fun s => s.control == 5 && !s.released && s.pending),
      ("packet before Stop",fun s => s.packet && s.control == 1),
      ("late packet",fun s => s.released && s.control == 5 && !s.packet),
      ("resolved",fun s => s.done expiry && !s.pending)]
  for (f,msg) in [(Fault.requireUnknown,"frozen recovery"),(.waitMarker,"frozen recovery"),
      (.publishZero,"wrong published end"),(.erase,"wrong published end")] do
    explore (reprStr f) ({} : State) (graph false f) State.rank (check false 3 f) [] (some msg)

-- Enumerate complete paths, not one representative per merged state.
def paths (expiry : Bool) (s : State) : Nat → List (List Action)
  | 0 => if s.done expiry then [[]] else []
  | fuel+1 => (next expiry 3 .ok s).flatMap fun (a,t) => (paths expiry t fuel).map (a :: ·)

end Zero

namespace JoinTrace

-- Setup leaves both Won messages in flight and the worker admission
-- unread. A can have a real unmarked group in its local handoff already.
def three (lead pad : Nat) (queued dropGuest : Bool) : Run Round := do
  let o ← prepare 2 lead pad
  restored o
  pair 1 0 false dropGuest
  let r : Round := ⟨o,1,0⟩
  let a ← source 0
  let b ← source 1
  r.sourceControl b
  r.sourceControl a
  r.armed
  shortcut 1 2 false
  act "empty:0:1"
  let floor ← r.distribute a b
  if queued then advance 0 0 0 false
  r.win
  r.win (some 1)
  route 0 2 "Committed"
  observe "replayed:0:2" "-"
  require (floor == 1) "wrong first coverage floor"
  return r

def confirmedPair : Run Unit := do
  -- B predicted one tick farther than A. Give A the next actual before
  -- advancing; each subsequent delivery acknowledges the previous one.
  for n in [2:5] do
    let b ← source 1
    send 0 b 2 n (n+1) n
    deliver 1 0
    drain 0 (← inputs 0 b n (n+1))
    ack 0 1 2 (n+1)
    advance 0 (11+n)
    let a ← source 0
    send 1 a 2 n (n+1) (n+1)
    deliver 0 1
    drain 1 (← inputs 1 a n (n+1))
    ack 1 0 2 (n+1)
    advance 1 (32+n)
  let a ← game 0
  let b ← game 1
  require (min a.published b.published ≥ 5 && a.rendered.take 5 == b.rendered.take 5) "survivor divergence"

def zero (pad : Nat) (expiry queuedMarker : Bool) (actions : List Zero.Action)
    (markedLead := 0) : Run Unit := do
  let lead := if expiry then 255-pad else markedLead
  let first := 1+lead+pad
  let r ← three lead pad expiry false
  if queuedMarker then admit r.offer 1
  else
    act "lost:0:2"
    events 0 "Lost2,"
    drainSlot r.offer 1
  -- Predict the authority's exact button, but without its membership marker.
  advance 1 32
  let b ← source 1
  send 0 b 2 1 2 1
  deliver 1 0
  drain 0 (← inputs 0 b 1 2)
  ack 0 1 2 2
  if queuedMarker then
    advance 0 0 0 false
    act "lost:0:2"
    events 0 "Lost2,"
  let mut state : Zero.State := {}
  for action in actions do
    let some (_,t) := (Zero.next expiry first .ok state).find? (·.1 == action)
      | throw (IO.userError "invalid zero schedule")
    match action with
    | .won => act "receive:0:1"
    | .stop =>
      transfer 0 1 "stop:2.3:0:2:false:-"
      events 1 "Lost2,"
      route 1 2 "closed"
    | .report => observe "take:1:0" "report:2.3:0"
    | .receive => act "receive:1:0"
    | .commit => transfer 0 1 "commit:2.3:0"
    | .absent => transfer 0 1 "absent:2.3"
    | .release =>
      if expiry || queuedMarker then apply 0 else advance 0 0
      send 1 (← source 0) 2 1 2 2
    | .packet => deliver 0 1
    let mut host := ""
    let mut guest := ""
    if action == .packet then guest ← inputs 1 (← source 0) 1 2
    if !expiry && t.released && t.control ≥ 4 && !(state.released && state.control ≥ 4) then
      host ← closed 0 ((← get).byKey 3) first
    if t.ends != state.ends then guest := guest ++ (← closed 1 ((← get).byKey 3) first)
    drain 0 host
    drain 1 guest
    events 0
    events 1
    if action == .packet then
      ack 1 0 2 2
      advance 1 33
    state := t
  require (state.done expiry && !state.pending) "incomplete zero schedule"
  confirmedPair

end JoinTrace

namespace JoinTrace

-- A has produced tick 1 but Network has not applied it. The plain group
-- crosses the inclusive deadline T=1. No one asks to disconnect D.
def expireQueued (r : Round) : Run Unit := do
  drainSlot r.offer 1
  act "receive:0:1"
  r.notice
  route 1 2 "Committed"
  events 0
  route 0 2 "Committed"
  apply 0
  route 0 2 "closed"
  events 0 "Kicked2,"
  transfer 0 2 "kicked"
  events 2 "kicked,"
  transfer 0 1 "stop:2.3:0:1:false:-"
  events 1 "Kicked2,"
  route 1 2 "closed"
  drain 1
  transfer 1 0 "report:2.3:0"
  drain 0
  transfer 0 1 "absent:2.3"
  drain 1
  transfer 0 1 "commit:2.3:0"
  drain 1
  events 0
  events 1
  advance 1 32
  let b ← source 1
  send 0 b 2 1 2 1
  deliver 1 0
  drain 0 (← inputs 0 b 1 2)
  send 1 (← source 0) 2 1 2 2
  deliver 0 1
  drain 1 (← inputs 1 (← source 0) 1 2)
  ack 1 0 2 2
  advance 1 33
  confirmedPair

def connectedExpiry : Run Unit := do
  expireQueued (← three 255 0 true false)

-- Only decoded, consecutive inputs count at Stop. Exchange every missing
-- original before installing the same end and continuing through entry.
def settleDonor (donor : Stream) (host guest : Nat) : Run Unit := do
  for t in [host:guest] do
    transfer 2 0 s!"data:1.2:{t}"
    drain 0 (← inputs 0 donor t (t+1))
  transfer 2 0 s!"report:1.2:{guest}"
  let endTick := max host guest
  drain 0 (← closed 0 donor endTick)
  for t in [guest:host] do
    transfer 0 2 s!"data:1.2:{t}"
    drain 2 (← inputs 2 donor t (t+1))
  transfer 0 2 s!"commit:1.2:{endTick}"
  drain 2 (← closed 2 donor endTick)
  events 0
  events 2

-- B sends its last command to D alone. D takes no simulation step between
-- Won and Commit; recovery must still copy the original delta to A.
def donation (extra : Bool) : Run Unit := do
  let r ← three 0 0 false false
  act "receive:0:1"
  r.notice
  live 2
  let a ← source 0
  let b ← source 1
  let historyA ← inputs 2 a 0 1
  let historyB ← inputs 2 b 0 1
  drain 2 ("live," ++ historyA ++ historyB)
  shortcut 1 2
  advance 1 32
  let donor ← source 1
  send 0 donor 2 1 2 1
  act "drop:1:0"
  copy 2 donor 3
  if extra then
    deliver 1 2
    drain 2 (← inputs 2 donor 1 2)
  act "lost:0:1"
  events 0 "Lost1,"
  transfer 0 2 "stop:1.2:1:2:false:0"
  events 2 "Lost1,"
  route 2 1 "closed"
  if !extra then deliver 1 2 false
  drain 2
  admit r.offer 1
  settleDonor donor 1 (if extra then 2 else 1)
  entry r false 0 "" false true

-- An original can race D's notice, not establish it. Even a successful
-- private decode must not publish an input, send a trial receipt or let
-- the learner start sending. Both installed routes stay private.
def stillPreparing : Run Unit := do
  route 2 0 "Preparing"
  route 2 1 "Preparing"
  observe "link:2:1" "none"
  shortcut 2 1 false
  act "quiet:2 empty:2:0"
  drain 2
  -- Alice may have assigned the marker, but D has not received it.
  let g ← game 2
  require (g.history.isSome && !g.slices.any (·.serial == g.localKey)) "already live"
  observe "status:2" s!"{g.tip}:-:true:{g.delay}"
  events 2

def learnDonor (r : Round) (donor : Stream) (untilTick : Nat) : Run Unit := do
  r.notice
  live 2
  let a ← inputs 2 (← source 0) 0 1
  let b ← inputs 2 donor 0 untilTick
  drain 2 ("live," ++ a ++ b)

-- Alice has decided and Bob has learned the decision. His upload is lost.
-- Deliver the sole copy exactly once, moving only D's notice around it.
def noticeRace (copyFirst : Bool) : Run Unit := do
  let r ← three 0 0 false false
  act "receive:0:1"
  route 1 2 "Committed"
  shortcut 1 2
  advance 1 32
  let donor ← source 1
  send 0 donor 2 1 2 1
  act "drop:1:0"
  copy 2 donor 3
  if !copyFirst then learnDonor r donor 1
  deliver 1 2
  if copyFirst then stillPreparing else drain 2 (← inputs 2 donor 1 2)
  act "lost:0:1"
  events 0 "Lost1,"
  if copyFirst then learnDonor r donor 2
  transfer 0 2 "stop:1.2:1:2:false:0"
  events 2 "Lost1,"
  route 2 1 "closed"
  drain 2
  admit r.offer 1
  settleDonor donor 1 2
  entry r false 0 "" false true

-- Neither guest has received Won. Bob learns D's decision from Alice's
-- marker, and D sees the real shortcut before seeing that same marker.
def markerDonation : Run Unit := do
  let r ← three 0 0 false false
  admit r.offer 1
  advance 0 44
  let a ← source 0
  let marker ← records a 1 2
  observe "batch:0" s!"1:2:i1/1/1/{marker};2:3:i1/1/0/{marker}"
  deliver 0 1
  drain 1 (← inputs 1 a 1 2)
  ack 1 0 2 2
  shortcut 1 2
  advance 1 32
  let donor ← source 1
  send 0 donor 2 1 2 2
  act "drop:1:0"
  copy 2 donor 3
  deliver 1 2
  stillPreparing
  deliver 0 2
  live 2
  let x ← inputs 2 a 0 1
  let y ← inputs 2 donor 0 2
  drain 2 ("live," ++ x ++ y ++ (← inputs 2 a 1 2))
  ack 2 0 3 2
  r.notice
  drain 2
  act "lost:0:1"
  events 0 "Lost1,"
  transfer 0 2 "stop:1.2:1:2:false:0"
  events 2 "Lost1,"
  drain 2
  settleDonor donor 1 2
  advance 2 61
  advance 2 62
  let d ← source 2
  send 0 d 3 1 2 2
  deliver 2 0
  drain 0 (← inputs 0 d 1 2)
  advance 0 45
  let host ← game 0
  let guest ← game 2
  require (min host.published guest.published ≥ 2 && host.rendered.take 2 == guest.rendered.take 2)
    "marker donation changed confirmed play"

inductive GapFill where
  | beforeWon | afterWon | afterStop
  deriving BEq

-- Alice has only tick 1 beyond the grant. Its relay is in flight when
-- Bob's [2,4) shortcut arrives at D. A held run is not contact or custody.
def heldDonor (fill : GapFill) : Run Unit := do
  let r ← three 0 0 false false
  admit r.offer 1
  act "receive:0:1"
  advance 1 32
  let b ← source 1
  send 0 b 2 1 2 1
  deliver 1 0
  drain 0 (← inputs 0 b 1 2)
  observe "batch:0" "1:2:a2/2;2:3:t1/2/1/."
  deliver 0 1
  shortcut 1 2
  advance 1 33
  advance 1 34
  let donor ← source 1
  send 0 donor 2 2 4 1
  act "drop:1:0"
  copy 2 donor 3
  deliver 1 2 false
  stillPreparing
  if fill == .beforeWon then
    deliver 0 2
    -- A host packet unlocked privately held originals. It must not
    -- credit those originals to the trial path.
    stillPreparing
  learnDonor r donor (if fill == .beforeWon then 4 else 1)
  if fill == .afterWon then
    deliver 0 2
    drain 2 (← inputs 2 donor 1 4)
  act "lost:0:1"
  events 0 "Lost1,"
  transfer 0 2 "stop:1.2:2:2:false:0"
  events 2 "Lost1,"
  route 2 1 "closed"
  if fill == .afterStop then deliver 0 2 false
  drain 2
  settleDonor donor 2 (if fill == .afterStop then 1 else 4)
  entry r false 0 "" false true

-- Hold the marker for B while D learns it and sends its first real input.
def firstPacket (toHost : Bool) : Run Stream := do
  let r ← three 0 0 false false
  admit r.offer 1
  act "receive:0:1"
  r.notice
  live 2
  let x ← inputs 2 (← source 0) 0 1
  let y ← inputs 2 (← source 1) 0 1
  drain 2 ("live," ++ x ++ y)
  advance 1 32
  let b ← source 1
  send 0 b 2 1 2 1
  deliver 1 0
  drain 0 (← inputs 0 b 1 2)
  -- Lose the unbound host relay, not an imaginary mesh packet. D can
  -- still predict B's tick 1 once the authority marker arrives.
  observe "batch:0" "1:2:a2/2;2:3:t1/2/1/."
  deliver 0 1
  act "drop:0:2"
  advance 0 0
  let a ← source 0
  send 1 a 2 1 2 2
  send 2 a 3 1 2 0
  deliver 0 2
  drain 2 (← inputs 2 a 1 2)
  ack 2 0 3 2
  shortcut 2 1
  advance 2 55
  advance 2 56
  let d ← source 2
  send 0 d 3 1 2 2
  if toHost then
    deliver 2 0
    drain 0 (← inputs 0 d 1 2)
  else act "drop:2:0"
  copy 1 d 3
  return d

-- The same bytes cannot establish contact before the marker, but become
-- the sole surviving copy afterwards. B must upload them on Stop.
def originalDonor : Run Unit := do
  let d ← firstPacket false
  route 1 2 "Committed"
  act "empty:0:1"
  act "save:2:1:0"
  deliver 2 1 false
  drain 1
  act "quiet:1"
  deliver 0 1
  drain 1 (← inputs 1 (← source 0) 1 2)
  ack 1 0 2 2
  observe "duplicate:2:1:0" "true"
  drain 1 (← inputs 1 d 1 2)
  -- B's Have informs Alice of possession, not custody. With no upload
  -- at Alice the Stop must still advertise the original prefix.
  observe "udp:1" "0:2:a3/2"
  deliver 1 0
  drain 0
  act "lost:0:2"
  events 0 "Lost2,"
  transfer 0 1 "stop:2.3:1:2:false:1"
  events 1 "Lost2,"
  transfer 1 0 "data:2.3:1"
  drain 0 (← inputs 0 d 1 2)
  transfer 1 0 "report:2.3:2"
  drain 0 (← closed 0 d 2)
  transfer 0 1 "commit:2.3:2"
  drain 1 (← closed 1 d 2)
  advance 1 33
  confirmedPair

-- Stop carries an absolute origin but B does not yet have the deciding
-- authority input. Stage the repair and the end without releasing either.
def delayed (late : Bool) : Run Unit := do
  let d ← firstPacket true
  let a ← source 0
  act "lost:0:2"
  events 0 "Lost2,"
  transfer 0 1 "stop:2.3:2:2:false:1"
  events 1 "Lost2,"
  deliver 2 1 false
  transfer 1 0 "report:2.3:1"
  drain 0 (← closed 0 d 2)
  transfer 0 1 "data:2.3:1"
  drain 1
  if late then
    transfer 0 1 "commit:2.3:2"
    drain 1
  advance 1 33
  require ((← game 1).published == 1) "confirmed past hidden decision"
  deliver 0 1
  let marked ← inputs 1 a 1 2
  let repair ← inputs 1 d 1 2
  if late then drain 1 (marked ++ repair ++ (← closed 1 d 2))
  else
    drain 1 (marked ++ repair)
    transfer 0 1 "commit:2.3:2"
    drain 1 (← closed 1 d 2)
  -- B has already sampled tick 2: the next upload includes the ACK.
  confirmedPair

end JoinTrace

namespace JoinTrace

-- The replacement connection is prepared before the previous Report.
-- Deliver the old announcement only after B has opened its new trial.
def unresolved : Run Unit := do
  let r ← three 0 2 false false
  act "lost:0:2"
  events 0 "Lost2,"
  act "retire:2"
  let o ← prepare 2 2 0
  restored o
  act "receive:0:1"
  transfer 0 1 "stop:2.3:0:2:false:-"
  events 1 "Lost2,"
  act "empty:0:2"
  transfer 1 0 "report:2.3:0"
  transfer 0 1 "commit:2.3:0"
  drain 1
  drainSlot r.offer 1
  act "empty:0:2"
  advance 0 12
  let old := (← get).byKey r.offer.serial
  replace {old with closed := some old.first}
  drain 0 (← closed 0 old old.first)
  let a ← source 0
  let b ← source 1
  let fresh : Round := ⟨o,2,0⟩
  fresh.sourceControl b
  fresh.sourceControl a
  transfer 0 2 s!"closed:{old.period}:{old.first}"
  fresh.armed
  route 1 2 "closed"
  shortcut 1 2 false
  send 1 a 2 1 2 1
  deliver 0 1
  let marker ← inputs 1 a 1 2
  drain 1 (marker ++ (← closed 1 old old.first))
  route 1 2 "closed"
  ack 1 0 2 2
  fresh.promote (← fresh.distribute a b)
  fresh.win (some 1)
  advance 0 13
  let next ← source 0
  send 1 next 2 2 3 1
  send 2 next 4 2 3 0
  deliver 0 2
  live 2
  let x ← inputs 2 a 0 2
  let y ← inputs 2 b 0 1
  let endOld ← closed 2 old old.first
  let z ← inputs 2 next 2 3
  drain 2 ("live," ++ x ++ endOld ++ y ++ z)
  deliver 0 1
  drain 1 (← inputs 1 next 2 3)
  act "receive:0:1"
  fresh.notice
  shortcut 2 1
  for _ in [:5] do advance 2 65
  let member ← source 2
  require (member.j == old.first+1 && (← game 2).sampled == 1) "wrong returning sample"
  send 0 member 4 4 5 3
  copy 1 member 4
  for i in [0,1] do
    deliver 2 i
    drain i (← inputs i member 4 5)
    events i
  advance 0 14
  for _ in [:4] do advance 1 32

end JoinTrace
