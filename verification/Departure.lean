import Recovery
import Trace

namespace Departure
open Trace

/-- Leave consumes the network worker. Its last applied assignment, even
    if unsent, determines the declaration. The host seals independently. -/
def leave (source : Nat) : Run Bool := do
  let applied := (← game source).applied
  act s!"leave:{source} quiet:{source}"
  transfer source 0 s!"leave:{applied}"
  empty source 0
  events 0 s!"Left{source},"
  observe s!"stats:0:{source}" "closed"
  let h := (← game 0).count source
  let early := Recovery.finalAt h (some applied)
  if early then install 0 source h else observe "drain:0" "facts:"
  return early

/-- Same deliveries and lockstep attempts. Vary only whether the third
    assignment reaches Network before Leave. No ACK reaches the
    departing player. The last applied assignment may be unsent. -/
def blocked (applyThird lag : Bool) : Run Unit := do
  delay 2 1
  advance 2 23
  send 2 (if lag then [0] else [0,1]) (if lag then [1] else [])
  -- Keep the independent shortcut in transport. Lose the host relay
  -- separately so that B can still be behind at Stop.
  act "send:0"
  ask 2 24 applyThird
  for i in [0,1] do
    delay i 7
    advance i (i+1)
  for i in [0,1] do send i [1-i]
  let early ← leave 2
  let x ← notify 2 1 2 "Left" early
  if lag then act "late:2:1"
  for _ in [:3] do
    for i in [0,1] do advance i (i+3)
  let host := if applyThird then 2 else 3
  unless (← game 0).published == host && (← game 1).published == (if lag then 0 else host) do
    throw (IO.userError "wrong lockstep progress before report")
  empty 0 1
  x.report
  decide 2
  x.download
  for i in [0,1] do
    for _ in [:4] do advance i (i+5)
    unless (← game i).published ≥ 4 do throw (IO.userError "stalled after Commit")
    observe s!"drain:{i}" "facts:"
    empty i (1-i)
    events i

/-- Both games guessed D was present at zero. B disappears with its
    Report still in transport. The other guest must still get both commits. -/
def overlap : Run Unit := do
  ask 0 11
  ask 1 21
  let early ← leave 2
  let d ← notify 2 1 0 "Left" early
  let _ ← notify 2 3 0 "Left" early
  observe "take:3:0" "report:2:0"
  d.report
  empty 0 1
  lost 3
  decide 2
  act "receive:3:0"
  observe "drain:0" "facts:"
  let b ← notify 3 1 0
  d.download
  b.report
  decide 3
  b.download
  for i in [0,1] do
    empty i (1-i)
    finish i
    send i [1-i]
  for i in [0,1] do advance i (i+2)

/-- Both requests reach the host before either Stop leaves its queue.
    D ends at one and C at zero. Each end must survive the other recovery. -/
def twoLeaves : Run Unit := do
  advance 3 11
  send 3 [0,1]
  let first ← leave 3
  let second ← leave 2
  let d ← notify 3 1 1 "Left" first
  let c ← notify 2 1 0 "Left" second

  -- Failed sessions also drain no updates. Check that each receiver stays live.
  d.report
  events 0
  decide 3
  c.report
  events 0
  decide 2
  d.download
  events 1
  c.download
  events 1
  empty 0 1
  empty 1 0

def last : Run Unit := do
  let _ ← leave 2
  act "lost:0:2"
  observe "drain:0" "facts:"
  events 0
  advance 0 1

/-- Untrusted claims below and far above h=1. The survivor uploads the
    second input in either case. No early end, truncation or waiting. -/
def mismatch (bytes : String) : Run Unit := do
  advance 2 11
  send 2 [0,1]
  advance 2 12
  send 2 [1]
  act s!"inject:2:0:5:{bytes}"
  events 0 "Left2,"
  observe "drain:0" "facts:"
  let x ← notify 2 1 1 "Left"
  x.upload
  x.report
  decide 2
  x.download

/-- Inject a complete control frame on an authenticated route. Observe the
    terminal reason and check no contradictory fact made it to the inbox. -/
def reject (sender receiver : Nat) (bytes : String) (reason := "inconsistent,") : Run Unit := do
  act s!"inject:{sender}:{receiver}:{bytes}"
  events receiver reason
  observe s!"drain:{receiver}" "facts:"
  empty receiver sender

/-- Tag 1, source 2 incarnation 3, tick 0. The two record bytes encode a 33-byte
    zero run (the default button). Exercise the *same* record on an ordinary
    open repair, then try to extend a voluntary end of zero. -/
def extraData (upload early : Bool) : Run Unit := do
  if early then discard (leave 2) else lost 2
  let x ← notify 2 1 0 (if early then "Left" else "Lost") early
  if !upload then
    x.report
    events 0
  let sender := if upload then 1 else 0
  let receiver := 1-sender
  let bytes := "1:2:3:0:2:133:1"
  if early then reject sender receiver bytes
  else
    act s!"inject:{sender}:{receiver}:{bytes}"
    events receiver
    observe s!"drain:{receiver}" "facts:2/0=0,"

/-- The guest reports zero after Stop at one. Each zero delta decodes
    to a default button. An ordinary Stop allows both records. A final
    Stop requires exactly one, even before the guest publishes its end. -/
def lagged (early : Bool) (records : Nat) : Run Unit := do
  act s!"inject:0:1:0:2:3:1:0:{early.toNat}:1:0"
  events 1 "Left2,"
  observe "drain:1" "facts:"
  observe "take:1:0" "report:2:0"

  for tick in [:records] do
    let bytes := s!"1:2:3:{tick}:2:133:1"
    if early && tick == 1 then return ← reject 0 1 bytes
    act s!"inject:0:1:{bytes}"
    events 1
    observe "drain:1" s!"facts:2/{tick}=0,"

  let endTick := if early then 1 else records
  let bytes := s!"3:2:3:{endTick}"
  if records < endTick then return ← reject 0 1 bytes "invalid0,"
  act s!"inject:0:1:{bytes}"
  events 1
  observe "drain:1" s!"facts:L2/{endTick},"

def conflict (lag : Bool) : Run Unit := do
  advance 2 11
  send 2 (if lag then [0] else [0,1])
  let early ← leave 2
  let x ← notify 2 1 1 "Left" early
  x.report
  events 0
  decide 2
  reject 0 1 (if lag then "3:2:3:0" else "3:2:3:2")

def longer : Run Unit := do
  advance 2 11
  send 2 [1]
  act "inject:2:0:5:0"
  events 0 "Left2,"
  install 0 2 0
  transfer 0 1 "stop:2:0:0:true"
  events 1 "inconsistent,"
  observe "drain:1" "facts:"
  empty 1 0

def all (out : IO.FS.Handle) : IO Unit := do
  for lag in [false,true] do
    for applied in [false,true] do
      run out s!"blocked-{applied}-{lag}" [0,1,2] (blocked applied lag) (fun i => if i == 2 then 8 else 0)
    run out s!"conflict-{lag}" [0,1,2] (conflict lag)
  run out "early-overlap" [0,1,2,3] overlap
  run out "last" [0,2] last (fun _ => 0)
  run out "short-claim" [0,1,2] (mismatch "0")
  run out "long-claim" [0,1,2] (mismatch "255:255:255:255:15")
  run out "longer-prefix" [0,1,2] longer
  for upload in [false,true] do
    for early in [false,true] do
      run out s!"data-{upload}-{early}" [0,1,2] (extraData upload early)
  for tag in [1,2] do
    run out s!"invalid-final-{tag}" [0,1,2] (reject 0 1 s!"0:2:3:0:{tag}:1:1:0" "invalid0,")
  run out "two-leaves" [0,1,2,3] twoLeaves
  run out "ordinary-extension" [0,1,2] (lagged false 2)
  for records in [:3] do
    run out s!"lagged-{records}" [0,1,2] (lagged true records)

end Departure
