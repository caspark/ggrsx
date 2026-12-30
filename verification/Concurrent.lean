import Joining

namespace JoinTrace

-- Two allocations share S=0 and H=0. Hold one Ready on its control link.
-- The other wins regardless of allocation order. In the next round the
-- first winner has a future origin, but has not sampled anything yet.
def concurrent (reverse : Bool) : Run Unit := do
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
    discard (r.direct host)
  let (winner,loser) := if reverse then (second,first) else (first,second)
  let d := winner.offer.id
  let e := loser.offer.id
  observe s!"take:{e}:0" s!"ready:{loser.number}"
  winner.promote 1
  act s!"receive:{e}:0"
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
  fresh.sourceControl next
  fresh.sourceControl earlier
  fresh.arm earlier
  past loser.offer 0 [next]
  history loser.offer 0 [next]
  fresh.armed
  advance e 90
  replayed loser.offer
  let floor ← fresh.direct next
  act s!"empty:{e}:0"
  act s!"empty:0:{e}"
  drain 0
  -- The previous decision fixes F even though D has never attempted J.
  require ((← game d).sampled == 0 && earlier.first > next.applied) "not a future route"
  let tag := max winner.offer.serial loser.offer.serial
  act s!"timer:{d}:0"
  observe s!"udp:{d}" s!"{e}:{tag}:r3:probe"
  deliver d e
  observe s!"udp:{e}" s!"{d}:{tag}:r3:echo"
  deliver e d
  transfer d 0 s!"vote:3:{earlier.first}"
  fresh.promote (min floor earlier.first)
  fresh.win d
  let last := (← game 0).tip
  require (last < earlier.j) "waited for first participation"
  advance 0 17
  let marked ← source 0
  -- Both in-band decisions can cross the pending Won notifications.
  for o in [a,b] do send o.id marked o.serial last (last+1) 0
  for id in [d,e] do
    deliver 0 id
    if id == e then
      live e
      let staged ← inputs e marked 1 2
      drain e ("live," ++ staged ++ (← inputs e marked 2 3))
    else drain d (← inputs d marked 2 3)
    ack id 0 (if id == d then winner.offer.serial else loser.offer.serial) 3
  for _ in [:2] do advance e 54
  let later ← source e
  require (later.j < earlier.j && (← game e).sampled == 1) "wrong activation order"
  send 0 later later.serial 2 3 3
  send d later tag 2 3 0
  for id in [0,d] do
    deliver e id
    drain id (← inputs id later 2 3)
    ack id e (if id == d then tag else later.serial) 3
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
  send e real tag earlier.first real.applied 3
  for id in [0,e] do
    deliver d id
    drain id (← inputs id real earlier.first real.applied)
    ack id d (if id == e then tag else real.serial) real.applied
    events id
  advance 0 18
  advance e 55
  require ((← game 0).published ≥ 3 && (← game e).published ≥ 3) "second admission did not settle"

end JoinTrace
