import Joining
namespace JoinTrace

-- A delayed handoff can cross the deadline in its first group. Eligibility
-- belongs to the first pad, not the last button. Continue without receipts
-- until a stalled attempt has consumed its last fresh sample.
def limit : Run Unit := do
  let o ← prepare 7 128 127 20 127
  restored o 127
  advance 0 11
  let r : Round := ⟨o,1,0⟩
  r.sourceControl (← source 0)
  r.armed
  r.promote (← r.direct (← source 0))
  r.notice
  live 7
  drain 7 ("live," ++ (← inputs 7 (← source 0) 0 1))
  delay 0 127
  advance 0 12
  let d := (← get).byKey o.serial
  require (d.marker == some 1 && d.first == 256) "fill failed at deadline"
  let stop := d.first+127
  -- No remote fact can arrive during this block. Observe every assignment
  -- and batch completion; compare all frames at the end rather than printing
  -- each unchanged prefix hundreds of times.
  for _ in [2:stop] do
    observe "ask:0:13" "1"
    act "apply:0"
    observe "finish:0:0" "1"
    act "apply:0"
  let a ← source 0
  let all := a.values ++ Array.replicate (stop-2) 13
  replace {a with values := all, applied := all.size}
  let w ← get
  change 0 fun g =>
    let v := g.see a.serial all.size
    {v with completed := stop,published := d.first,sampled := stop,rendered := (List.range stop).map (w.frame v)}
  inspect 0 none
  advance 0 14
  advance 0 15
  let s ← source 0
  require (s.applied == 511 && (← game 0).tip == stop) "not at limit"
  observe "link:0:7" "0:1:1:256:510:0"
  for start in [1,129,257,385] do
    let endTick := min s.applied (start+128)
    send 7 s 2 start endTick 0
    deliver 0 7
    drain 7 (← inputs 7 s start endTick)
    if endTick < s.applied then
      observe "udp:7" s!"0:2:a1/{endTick}"
      act "drop:7:0"
  ack 7 0 2 s.applied
  observe "link:0:7" "0:511:511:256:0:0"
  events 0
  events 7

-- Lockstep: a learner must sample immediately at J, including when the
-- authority input for J has not arrived. A retry is not another command.
def lockstep (pad : Nat) : Run Unit := do
  let o ← prepare 7 1 pad 20 0
  restored o 0
  advance 0 11
  let r : Round := ⟨o,1,0⟩
  r.sourceControl (← source 0)
  r.armed
  r.promote (← r.direct (← source 0))
  advance 0 12
  let a ← source 0
  send 7 a 2 1 2 0
  deliver 0 7
  live 7
  let x ← inputs 7 a 0 1
  drain 7 ("live," ++ x ++ (← inputs 7 a 1 2))
  ack 7 0 2 2
  for i in [:4] do advance 7 (31+i)
  let d ← source 7
  require ((← game 7).tip == 2 && (← game 7).sampled == 1) "missed entry stall"
  send 0 d 2 d.first d.applied 2
  deliver 7 0
  drain 0 (← inputs 0 d d.first d.applied)
  ack 0 7 2 d.applied
  r.notice
  advance 0 13
  let next ← source 0
  send 7 next 2 2 3 d.applied
  deliver 0 7
  drain 7 (← inputs 7 next 2 3)
  advance 7 88
  require ((← game 7).sampled == 1 && (← game 7).published == 3) "retry rewrote entry"

end JoinTrace
