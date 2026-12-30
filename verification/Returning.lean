import Joining

namespace JoinTrace

-- Start with two ordinary participants. Save both input directions and
-- both real ACKs: even an ACK below the new origin would count as contact
-- on a current route. A correct rejection leaves no reply, fact or event.
def pair (id : Nat) (tick : Nat) (save := false) (dropGuest := false) : Run Unit := do
  advance 0 (11+tick)
  advance id (31+tick)
  let a ← source 0
  let b ← source id
  send id a b.serial tick (tick+1) tick
  send 0 b b.serial tick (tick+1) tick
  if save then
    act s!"save:0:{id}:0"
    act s!"save:{id}:0:0"
  deliver 0 id
  drain id (← inputs id a tick (tick+1))
  if dropGuest then act s!"drop:{id}:0"
  else
    deliver id 0
    drain 0 (← inputs 0 b tick (tick+1))
    observe "udp:0" s!"{id}:{b.serial}:a{b.serial}/{tick+1}"
    if save then act s!"save:0:{id}:2"
    deliver 0 id
  observe s!"udp:{id}" s!"0:{b.serial}:a{a.serial}/{tick+1}"
  if save then act s!"save:{id}:0:2"
  deliver id 0
  act "quiet:0"
  act s!"quiet:{id}"

def returning (stage markerFirst : Bool) : Run Unit := do
  pair 7 0 true
  pair 7 1
  let old ← source 7
  act "lost:0:7"
  events 0 "Lost7,"
  -- No other survivor: the host closes synchronously, not after a report.
  replace {old with closed := some 2}
  drain 0 (← closed 0 old 2)
  route 0 7 "closed"
  act "retire:7"
  let o ← prepare 7 1 1
  restored o
  if !stage then advance 0 13
  let cut := if stage then 1 else 2
  let r : Round := ⟨o,1,cut⟩
  let a ← source 0
  if !stage then
    past o 1 [a,old]
    history o 1 [a,old]
    advance 7 91
    replayed o
  r.sourceControl a
  if stage then transfer 0 7 s!"tail:{old.key}:1:."
  transfer 0 7 s!"closed:{old.period}:2"
  r.armed
  r.promote (← r.direct a)
  let mut tail := ""
  if stage then tail ← inputs 7 old 1 2
  tail := tail ++ (← closed 7 old 2)
  entry r markerFirst 1 tail true

-- The first offer was fully armed. Cancellation burns the number even if
-- the application never restored a second world on that connection.
def retry : Run Unit := do
  let first ← prepare 7 1 0
  restored first
  advance 0 11
  let r : Round := ⟨first,1,0⟩
  r.sourceControl (← source 0)
  r.armed
  discard (r.direct (← source 0) true)
  observe "cancel:0:7" "true"
  transfer 0 7 "cancel"
  events 7 "cancelled,"
  act "retire:7"
  let o ← prepare 7 1 0
  restored o
  advance 0 12
  let fresh : Round := ⟨o,2,1⟩
  fresh.sourceControl (← source 0)
  fresh.armed
  fresh.beginTrial
  send 7 (← source 0) o.serial 1 2 0 2
  stale 0 7 1
  stale 7 0 1
  deliver 0 7
  ack 7 0 o.serial 2 2
  fresh.promote 2
  entry fresh true 0

end JoinTrace

namespace JoinTrace

-- A missed B's first upload. Without a committed shortcut, D cannot
-- acquire B's unique record; a probe and Alice's trial ACK don't suffice.
-- Keep a real old round in flight across the synchronous removal.
def disposable : Run Unit := do
  let o ← prepare 2 1 0
  restored o
  pair 1 0 false true
  let r : Round := ⟨o,1,0⟩
  let a ← source 0
  let b ← source 1
  r.sourceControl b
  r.sourceControl a
  r.armed
  shortcut 1 2 false
  r.beginTrial
  observe "batch:0" "1:2:probe:1;2:3:t1/1/0/."
  deliver 0 1
  observe "udp:1" "0:2:echo:1:false"
  deliver 1 0
  events 2
  act "save:0:2:1"
  deliver 0 2
  observe "udp:2" "0:3:r1/1/1"
  act "save:2:0:1"
  deliver 2 0
  act "empty:0:2"
  events 2
  drain 2
  act "lost:0:1"
  events 0 "Lost1,"
  drain 0 (← closed 0 b 0)
  replace {b with closed := some 0}
  r.reset
  act "retire:1"
  let fresh : Round := ⟨o,2,0⟩
  fresh.sourceControl a
  transfer 0 2 s!"closed:{b.period}:0"
  fresh.armed
  fresh.beginTrial
  send 2 a o.serial 0 1 0 2
  stale 0 2 1
  stale 2 0 1
  deliver 0 2
  ack 2 0 o.serial 1 2
  fresh.promote 1
  let tail ← closed 2 b 0
  entry fresh true 0 tail

end JoinTrace
