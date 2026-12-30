import Joining

namespace JoinTrace

-- Forward a first real record on ordinary host service. The recipient's
-- Have travels back to Alice only, never to the original sender.
def forward (s other : Stream) (start stop : Nat) : Run Unit := do
  deliver s.id 0
  drain 0 (← inputs 0 s start stop)
  let receipt := s!"{s.id}:{s.serial}:a{s.serial}/{stop}"
  let relay := s!"{other.id}:{other.serial}:c{s.serial}/{start}/" ++ (← records s start stop)
  observe "batch:0" (if s.id < other.id then receipt ++ ";" ++ relay else relay ++ ";" ++ receipt)
  deliver 0 s.id
  deliver 0 other.id
  drain other.id (← inputs other.id s start stop)
  observe s!"udp:{other.id}" s!"0:{other.serial}:a{s.serial}/{stop}"
  deliver other.id 0

-- Two allocations share S=0 and H=0. Hold both trial receipts independently.
-- The other wins regardless of allocation order. In the next round the
-- first winner has a future origin, but has not sampled anything yet.
def secondRound (reverse : Bool) : Run (Round × Round) := do
  let a ← prepare 1 (if reverse then 0 else 3) (if reverse then 0 else 1)
  let b ← prepare 2 (if reverse then 3 else 0) (if reverse then 1 else 0)
  seed a
  seed b
  for o in [a,b] do
    restore o
    advance o.id 99
    replayed o
  advance 0 15
  let first : Round := ⟨a,1,0⟩
  let second : Round := ⟨b,2,0⟩
  let host ← source 0
  for r in [first,second] do
    r.sourceControl host
    r.armed
    r.beginTrial
    send r.offer.id host r.offer.serial 0 1 0 r.number
    deliver 0 r.offer.id
    events r.offer.id
    observe s!"udp:{r.offer.id}" s!"0:{r.offer.serial}:r{r.number}/1/1"
  let (winner,loser) := if reverse then (second,first) else (first,second)
  let d := winner.offer.id
  let e := loser.offer.id
  deliver d 0
  winner.promote 1
  deliver e 0 false
  winner.notice
  live d
  drain d ("live," ++ (← inputs d host 0 1))
  loser.reset
  drain 0
  advance 0 16
  let next ← source 0
  send d next winner.offer.serial 1 2 0
  deliver 0 d
  drain d (← inputs d next 1 2)
  ack d 0 winner.offer.serial 2
  let earlier := (← get).byKey winner.offer.serial
  let fresh : Round := ⟨loser.offer,3,1⟩
  past loser.offer 0 [next]
  history loser.offer 0 [next]
  advance e 90
  replayed loser.offer
  fresh.sourceControl earlier
  fresh.sourceControl next
  fresh.armed
  shortcut d e false
  drain 0
  -- The previous decision fixes F even though D has never attempted J.
  require ((← game d).sampled == 0 && earlier.first > next.applied) "not a future route"
  return (winner,fresh)

def concurrent (reverse : Bool) : Run Unit := do
  let (winner,fresh) ← secondRound reverse
  let d := winner.offer.id
  let e := fresh.offer.id
  let earlier := (← get).byKey winner.offer.serial
  let next ← source 0
  fresh.promote (← fresh.distribute next earlier true)
  fresh.win d
  let last := (← game 0).tip
  require (last < earlier.j) "waited for first participation"
  advance 0 17
  let marked ← source 0
  -- Both in-band decisions can cross the pending Won notifications.
  let frames ← records marked last (last+1)
  let primary := s!"i1/{last}/0/{frames}"
  observe "batch:0" s!"1:2:{primary};2:3:{primary}"
  for id in [d,e] do
    deliver 0 id
    if id == e then
      live e
      let staged ← inputs e marked 1 2
      drain e ("live," ++ staged ++ (← inputs e marked 2 3))
    else drain d (← inputs d marked 2 3)
    ack id 0 (if id == d then winner.offer.serial else fresh.offer.serial) 3
  for _ in [:2] do advance e 54
  let later ← source e
  require (later.j < earlier.j && (← game e).sampled == 1) "wrong activation order"
  send 0 later later.serial 2 3 3
  forward later earlier 2 3
  fresh.notice
  act s!"receive:0:{d}"
  for id in [d,e] do
    events id
    drain id
  -- Both ends now have a real reverse prefix. D's first transmitted delta
  -- follows its single implicit default, and is donated to E as well as A.
  for _ in [:earlier.j+1] do advance d 64
  let real ← source d
  send 0 real real.serial earlier.first real.applied 3
  forward real later earlier.first real.applied
  events 0
  events e
  advance 0 18
  advance e 55
  require ((← game 0).published ≥ 3 && (← game e).published ≥ 3) "second admission did not settle"

-- An echo about an unstarted source and Alice's own view of that source
-- must agree when she commits. Neither observation alone is enough.
inductive Start where
  | none | beforeEcho | afterEcho
  deriving BEq

def futureSource (start : Start) : Run Unit := do
  let (winner,fresh) ← secondRound false
  let earlier := (← get).byKey winner.offer.serial
  let a ← source 0
  require (earlier.first == 5 && earlier.j == 4) "wrong future origin"
  fresh.beginTrial
  observe "batch:0" "1:2:probe:3;2:3:t3/1/1/M1.2/3/1."
  deliver 0 2
  drain 2
  observe "udp:2" "0:3:r3/1/2"
  let sample : Run Unit := do
    for _ in [:5] do advance 1 64
    send 0 (← source 1) 2 5 6 2
  if start == .beforeEcho then sample
  deliver 0 1
  observe "udp:1" s!"0:2:echo:3:{start != .beforeEcho}"
  -- Let the negative echo overtake the first upload on the same link.
  if start == .beforeEcho then act "save:1:0:9 drop:1:0"
  deliver 1 0
  if start == .afterEcho then
    sample
    deliver 1 0
    drain 0 (← inputs 0 (← source 1) 5 6)
  deliver 2 0
  if start != .none then
    act "empty:0:2"
    route 0 2 "Preparing"
    drain 0
    if start == .beforeEcho then
      observe "duplicate:1:0:9" "true"
      drain 0 (← inputs 0 (← source 1) 5 6)
    observe "batch:0" "1:2:a2/6;2:3:t3/2/5/."
    deliver 0 1
    deliver 0 2
    drain 2
    observe "udp:2" "0:3:r3/2/6"
    act "empty:0:2"
    route 0 2 "Preparing"
    drain 0
    deliver 2 0
  fresh.promote 2
  fresh.win (some 1)
  fresh.notice
  live 2
  let host ← inputs 2 a 1 2
  let guest ← if start == .none then pure "" else inputs 2 (← source 1) 5 6
  drain 2 ("live," ++ host ++ guest)
  for id in [0,1,2] do events id

end JoinTrace
