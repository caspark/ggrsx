import JoinTrace
import Cut

namespace JoinTrace

-- Separate a setup round from its offer: a reset preserves history, but
-- the same endpoint pair can no longer use the previous round's traffic.
structure Round where
  offer : Offer
  number : Nat
  h : Nat
  deriving Repr

def Round.sourceControl (r : Round) (s : Stream) :=
  transfer 0 r.offer.id s!"source:{s.period}:{r.number}:{r.h}"

def Round.armed (r : Round) := transfer 0 r.offer.id s!"armed:{r.number}:{r.h}"

def Round.arm (r : Round) (s : Stream) :=
  transfer 0 s.id s!"arm:{r.offer.key}:{r.number}:{r.h}:{s.first}:{s.marker.isSome && s.first ≥ r.h}"

def Round.ready (r : Round) := transfer r.offer.id 0 s!"ready:{r.number}"

def Round.win (r : Round) (toGuest : Option Nat := none) : Run Unit := do
  let to := toGuest.getD r.offer.id
  observe s!"take:0:{to}" s!"won:{r.offer.key}:{r.number}"

def Round.direct (r : Round) (s : Stream) (save := false) : Run Nat := do
  let i := r.offer.id
  let generation := max r.offer.serial s.serial
  let start := max r.h s.first
  send i s generation start s.applied 0 r.number
  if save then act s!"save:{s.id}:{i}:1"
  deliver s.id i
  observe s!"udp:{i}" s!"{s.id}:{generation}:r{r.number}:a{s.applied}"
  if save then act s!"save:{i}:{s.id}:1"
  deliver i s.id
  events i
  let x : Cut.Source := ⟨s.first,s.applied-510,s.applied,s.marker.isSome⟩
  let some floor := Cut.floor r.h 765 ⟨x,false,s.applied,s.applied,some s.applied⟩
    | throw (IO.userError "missing direct evidence")
  return floor

def Round.promote (r : Round) (c : Nat) : Run Unit := do
  r.ready
  r.win
  admit r.offer c

def Round.reset (r : Round) : Run Unit := do
  transfer 0 r.offer.id s!"reset:{r.number}"
  transfer r.offer.id 0 s!"released:{r.number}"
  route 0 r.offer.id "Preparing"
  drain r.offer.id
  events r.offer.id

def Round.notice (r : Round) : Run Unit := do
  act s!"receive:0:{r.offer.id}"
  route r.offer.id 0 "Committed"
  events r.offer.id

-- The receiver's application can intentionally delay restoration past
-- control delivery. No input is handed to Rollback until restore succeeds.
def past (o : Offer) (tick : Nat) (streams : List Stream) (sum : Option Nat := none) : Run Unit := do
  for s in streams do
    transfer 0 o.id s!"past:{s.key}:{tick}:."
  transfer 0 o.id s!"through:{tick+1}:{(sum.map toString).getD "-"}"

def history (o : Offer) (tick : Nat) (streams : List Stream) : Run Unit := do
  let mut facts := ""
  for s in streams do facts := facts ++ (← inputs o.id s tick (tick+1))
  change o.id fun g => {g with history := some (tick+1)}
  drain o.id (facts ++ s!"T{tick+1},")

def stale (i j slot : Nat) : Run Unit := do
  observe s!"duplicate:{i}:{j}:{slot}" "false"
  act s!"quiet:{j}"
  drain j
  events j

-- After the last history tick, use the same worker for entry. Delay Won
-- independently of the authority datagram, and observe each publication.
def entry (r : Round) (markerFirst : Bool) (target : Nat) (tail := "") (reuse := false) (alreadyLive := false) : Run Unit := do
  let o := r.offer
  let i := o.id
  let a ← source 0
  let t := a.applied
  let generation := o.serial
  let mut staged := "live," ++ tail
  if !markerFirst then
    unless alreadyLive do r.notice
    live i
    unless alreadyLive do drain i (staged ++ (← inputs i a r.h t))
    staged := ""
    advance i 91
    advance i 92
    require ((← game i).sampled == 0) "sample before marker"
  delay i target
  advance 0 44
  let host ← source 0
  send i host generation t host.applied 0
  deliver 0 i
  if markerFirst then
    live i
    staged := staged ++ (← inputs i host r.h t)
  drain i (staged ++ (← inputs i host t host.applied))
  route i 0 "Committed"
  ack i 0 generation host.applied
  let member := (← get).byKey o.serial
  let first := member.first
  let joined := member.j
  let hostLink := s!"{r.h}:{host.applied}:{host.applied}:{first}:0:0"
  let guestLink := s!"{first}:{first}:{first}:{host.applied}:0:0"
  observe s!"link:0:{i}" hostLink
  observe s!"link:{i}:0" guestLink
  if reuse then
    act "time:0:13"
    stale 0 i 0
    stale i 0 0
    stale 0 i 2
    stale i 0 2
    observe s!"link:0:{i}" hostLink
    observe s!"link:{i}:0" guestLink
  -- The decision, not Won, is sufficient for entry and the first send.
  for _ in [(← game i).tip:joined+1] do advance i 61
  let d ← source i
  require ((← game i).sampled == 1 && d.applied == joined+max o.pad target+1) "wrong first command"
  send 0 d generation first d.applied host.applied
  deliver i 0
  drain 0 (← inputs 0 d first d.applied)
  ack 0 i generation d.applied
  if markerFirst then
    unless alreadyLive do r.notice
    drain i
  -- Advance the host to one tick past the learner's first sample. Deliver
  -- the corresponding prefix with its actual reverse receipt.
  for n in [host.applied:joined+2] do advance 0 (40+n)
  let next ← source 0
  send i next generation host.applied next.applied d.applied
  deliver 0 i
  drain i (← inputs i next host.applied next.applied)
  ack i 0 generation next.applied
  advance i 62
  let resumed ← source i
  send 0 resumed generation d.applied resumed.applied next.applied
  deliver i 0
  drain 0 (← inputs 0 resumed d.applied resumed.applied)
  ack 0 i generation resumed.applied
  advance 0 49
  require ((← game 0).published > joined && (← game i).published > joined) "unconfirmed participation"
  events 0
  events i

def catching (lead pad target ticks : Nat) (markerFirst : Bool) : Run Unit := do
  advance 0 11
  let o ← prepare 7 lead pad
  seed o
  for n in [1:ticks+2] do advance 0 (11+n)
  let a ← source 0
  past o 1 [a]
  drain o.id
  restore o
  for n in [1:ticks+1] do
    if n > 1 then past o n [a]
    history o n [a]
    advance o.id 87
  replayed o
  let r : Round := ⟨o,1,ticks+1⟩
  r.sourceControl a
  r.armed
  let c ← r.direct a
  drain o.id
  r.promote c
  entry r markerFirst target

def checksum (bad : Bool) : Run Unit := do
  -- S=1 is not a checksum boundary. The replayed result at 2 must be
  -- checked locally, never sent as the new lifetime's ordinary report.
  advance 0 21
  let o ← prepare 7 0 0
  seed o
  advance 0 22 220
  advance 0 23
  let a ← source 0
  past o 1 [a] (some 220)
  restore o
  history o 1 [a]
  issue o.id 80
  act s!"empty:{o.id}:0"
  let sum := if bad then 221 else 220
  observe s!"finish:{o.id}:{sum}" "1"
  apply o.id
  change o.id fun g => {g with completed := g.tip,published := g.tip,restored := false}
  inspect o.id none
  if bad then
    events o.id "mismatch2,"
    act s!"lost:0:{o.id}"
    route 0 o.id "closed"
    advance 0 24 240
    return
  events o.id
  replayed o
  act s!"empty:{o.id}:0"
  let r : Round := ⟨o,1,2⟩
  r.sourceControl a
  r.armed
  r.promote (← r.direct a)
  r.notice
  live o.id
  drain o.id ("live," ++ (← inputs o.id a 2 3))
  advance o.id 81
  advance 0 24 240
  send o.id (← source 0) o.serial 3 4 0
  deliver 0 o.id
  drain o.id (← inputs o.id (← source 0) 3 4)
  advance o.id 82 241
  transfer o.id 0 "checksum:4:241"
  -- A's checksum is still speculative until it gets the first D input.
  events 0
  ack o.id 0 o.serial 4
  let d ← source o.id
  send 0 d o.serial 3 4 4
  deliver o.id 0
  drain 0 (← inputs 0 d 3 4)
  issue 0 25
  observe "finish:0:240" "1"
  apply 0
  events 0 "4:0=240:7=241,"
  events 0

def cancellation (evicted : Bool) : Run Unit := do
  advance 0 31
  let o ← prepare 7 2 1
  if evicted then
    for n in [:4] do advance 0 (32+n)
    transfer 0 7 s!"begin:{o.key}:1:2:1:20"
  else
    restored o
    advance 0 32
    let r : Round := ⟨o,1,1⟩
    r.sourceControl (← source 0)
    r.armed
    discard (r.direct (← source 0))
    observe "take:7:0" "ready:1"
    observe "cancel:0:7" "true"
    act "receive:7:0"
  transfer 0 7 "cancel"
  events 7 "cancelled,"
  route 0 7 "closed"
  observe "restore:7:1" "false"
  observe "cancel:0:7" "false"
  drain 0
  advance 0 39
  events 0

def rearm : Run Unit := do
  advance 0 11
  let o ← prepare 7 1 1 1
  restored o
  advance 0 12
  let r : Round := ⟨o,1,1⟩
  r.sourceControl (← source 0)
  r.armed
  discard (r.direct (← source 0))
  -- The next [2,3) burst and its ACK 3 will fit even the replacement cut.
  advance 0 13
  send 7 (← source 0) o.serial 2 3 0 1
  act "save:0:7:1"
  deliver 0 7
  observe "udp:7" "0:2:r1:a3"
  act "save:7:0:1"
  deliver 7 0
  observe "take:7:0" "ready:1"
  observe "take:0:7" "reset:1"
  act "receive:7:0"
  drain 0
  act "receive:0:7"
  transfer 7 0 "released:1"
  let a ← source 0
  past o 1 [a]
  history o 1 [a]
  advance 7 90
  replayed o
  let fresh : Round := ⟨o,2,2⟩
  fresh.sourceControl a
  fresh.armed
  send 7 a o.serial 2 3 0 2
  stale 0 7 1
  stale 7 0 1
  act "empty:7:0"
  deliver 0 7
  fresh.ready
  act "empty:0:7"
  drain 0
  ack 7 0 o.serial 3 2
  fresh.win
  admit o 3
  entry fresh true 1

end JoinTrace
