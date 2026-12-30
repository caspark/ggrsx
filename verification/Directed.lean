import Trace

open Trace

namespace Directed

/-- Neither the lagging recipient nor the authority has to reach the last
    input in simulation before it can accept a decision. -/
def unequal (donor : Nat) : Run Unit := do
  for tick in [:6] do
    advance 2 (2*tick+1)
    send 2 (if tick < 2 then [0,1] else [donor])
    -- Drop the relay before A can pack its own input alongside C's.
    act "send:0"
    advance 0 1
    send 0 [1]
    advance 1 2
    send 1 [0]
  lost 2
  let x ← notify 2 1 ((← game 0).count 2)
  x.upload
  x.report
  decide 2
  x.download
  for _ in [:6] do
    advance 0 1
    send 0 [1]
    advance 1 2
    send 1 [0]
  for i in [0,1] do
    inspect i
    unless (← game i).published ≥ 7 do throw (IO.userError "no progress after repair")

/-- B (3) alone has D's third press. C (1) can provide between zero and
    two presses. Lose B between arbitrary records, including just before
    its report. A queued upload on the closed link cannot extend D. -/
def interrupted (copied other : Nat) (earlyReport : Bool) : Run Unit := do
  advance 3 31
  send 3 [1]
  advance 3 32
  send 3 [1]
  for k in [:3] do
    advance 2 (11+k)
    send 2 (if k < other then [1,3] else [3]) (if k == 2 then [0] else [])
  ask 0 1
  ask 1 2
  lost 2
  let b ← notify 2 3 0
  let c ← notify 2 1 0
  if earlyReport then
    c.upload
    c.report
    observe "drain:0" "facts:"
    empty 0 1
  for k in [:copied] do data b.guest 0 b.source k
  let pending := if copied < 3 then s!"data:2:{copied}" else "report:2:3"
  observe "take:3:0" pending
  lost 3
  if earlyReport then decide 2
  act "receive:3:0 late:2:0 lost:0:3"
  events 0
  observe "drain:0" "facts:"
  -- The loss queues its own Stop before downloads made possible by it.
  -- The earlier decision is already immutable at the host.
  let y ← notify 3 1 0
  if !earlyReport then
    c.upload
    c.report
    decide 2
  c.download
  y.upload
  y.report
  decide 3
  y.download
  empty 0 1
  empty 1 0
  for i in [0,1] do
    unless (← game i).ends[2]? == some (max copied other) do throw (IO.userError "lost uploaded prefix")
    finish i
    inspect i
    send i [1-i]
  for _ in [:5] do
    for i in [0,1] do
      advance i (i+1)
      send i [1-i]
  for i in [0,1] do
    events i
    unless (← game i).published ≥ 5 do throw (IO.userError "no progress after second loss")

/-- After one delivered repair the writer can block or accept the rest
    into transport. In both cases the next Stop must follow the commit. -/
def duringDownload (inTransport : Bool) : Run Unit := do
  for k in [:3] do
    advance 2 (11+k)
    send 2 [3]
  lost 2
  let b ← notify 2 3 0
  let c ← notify 2 1 0
  c.report
  b.upload
  b.report
  decide 2
  data 0 1 2 0
  if !inTransport then lost 3
  for k in [1,2] do observe "take:0:1" s!"data:2:{k}"
  observe "take:0:1" "commit:2:3"
  if inTransport then lost 3
  for n in [2,3] do
    act "receive:0:1"
    accept 1 2 n
  act "receive:0:1"
  install 1 2 3
  let y ← notify 3 1 0
  y.report
  decide 3
  y.download
  for _ in [:5] do
    for i in [0,1] do
      advance i (21+i)
      send i [1-i]

/-- Hold a Report or the final data record on C's live link. B's loss
    must not invalidate C's queued reply. Both streams end together. -/
def simultaneous (donor : Nat) (holdReport : Bool) : Run Unit := do
  for i in [3,2] do
    for k in [:2] do
      advance i (10*i+k)
      send i [donor]
  lost 2
  let c ← notify 2 1 ((← game 0).count 2)
  if donor == 1 then
    data 1 0 2 0
    if holdReport then data 1 0 2 1
  let header := if holdReport then s!"report:2:{c.guestCount}" else "data:2:1"
  observe "take:1:0" header
  lost 3
  let y ← notify 3 1 ((← game 0).count 3)
  act "receive:1:0"
  if !holdReport then
    accept 0 2 2
    c.report
  decide 2
  c.download
  y.upload
  y.report
  decide 3
  y.download
  for _ in [:4] do
    for i in [0,1] do
      advance i (1+i)
      send i [1-i]

/-- Updates can be in transit in both directions. The network protocol closes
    the route while the game is busy. Rollback reads an older inbox first. -/
def stale : Run Unit := do
  advance 2 11
  send 2 [1]
  ask 0 1 false
  ask 1 2
  send 1 [0]
  lost 2
  let x ← notify 2 1 0
  x.upload
  finish 0 0 false
  observe "stats:0:1" "1:0:0"
  applyOutbox 0
  observe "stats:0:1" "1:0:1"
  send 0 [1]
  x.report
  -- The game reads the inputs already in its inbox before delivery of the stream end.
  advance 0 3
  decide 2
  x.download
  finish 1
  for _ in [:6] do
    advance 1 4
    send 1 [0]
    advance 0 5
    send 0 [1]

/-- Held bytes are immutable across another sample. -/
def held (both : Bool) : Run Unit := do
  advance 0 11
  send 0 [] [1]
  advance 0 12
  send 0 [] (if both then [1] else [])
  act "packet:0:1"
  accept 1 0 1
  if both then
    act "packet:0:1"
    accept 1 0 2
  advance 1 21
  advance 1 22

/-- Deliver only the suffix of a retransmission whose newer receipt is
    required. The first burst carries ACK 0 and the second carries ACK 1. -/
def heldAck : Run Unit := do
  advance 0 11
  send 0 [] [1]
  advance 1 21
  send 1 [] [0]
  act "packet:0:1"
  accept 1 0 1
  advance 1 22
  act "send:1:~0 timer:1:1000 send:1:~0"
  observe "stats:0:1" "0:0:1"
  observe "drain:0" "facts:"
  act "packet:1:0"
  accept 0 1 2
  observe "stats:0:1" "2:1:0"
  advance 0 12
  advance 0 13
  observe "stats:0:1" "2:1:2"

/-- A 128-record packet uses the entire per-call work allowance. The
    held successor, including its newer receipt, needs separate timer work.
    Sealing before the timer instead discards that unaccepted record. -/
def deferredAck (close : Bool) : Run Unit := do
  advance 0 11
  send 0 [] [1]
  delay 1 127
  advance 1 21
  send 1 [] [0]
  act "packet:0:1"
  accept 1 0 1
  advance 1 22
  act "send:1:~0 packet:1:0"
  accept 0 1 128
  observe "stats:0:1" "128:0:1"
  if close then
    lost 1
    decide 1
    act "timer:0:1"
    observe "drain:0" "facts:"
    act "quiet:0"
  else
    act "timer:0:1"
    accept 0 1 129
    observe "stats:0:1" "129:1:0"
  advance 0 12
  events 0

/-- At maximum settings both recipients can give D 255 inputs without
    receiving anything. D can then assign 510 before its first blocked retry.
    One recipient receives all of them, the other loses every datagram. -/
def window (donor : Nat) (ramp compact := false) : Run Unit := do
  if ramp then delay 0 127 else for i in [0,1,2] do delay i 127
  -- Compare the full initial shortcut pass with increasing delay by one
  -- per sample: 1 + 127*2 = 255 assignments either way.
  for i in [0,1] do
    for k in [:128] do
      if ramp && i == 1 then delay i k
      advance i (if compact && i == 1 then 7 else 1+i) (k == 127)
      send i [2]
      act s!"send:2:?{i}"
    unless (← game i).inputs.size == 255 do throw (IO.userError "sample bound")
  if ramp && donor == 0 then delay 2 127
  for k in [:383] do
    if ramp && donor == 1 && k < 128 then delay 2 k
    advance 2 (if compact && donor == 1 && k < 128 then 7 else 11+k%7) (k == 382)
    send 2 [donor]
    act s!"send:{donor}:?2"
  advance 2 40
  unless (← game 2).inputs.size == 510 do throw (IO.userError "pair bound")
  -- Only the actual authority link carries primary acknowledgments.
  observe "stats:2:0" (if donor == 0 then "255:510:0" else "255:0:510")
  observe "drain:0" "facts:"
  observe "drain:1" "facts:"
  unless (← game donor).count 2 == 510 && (← game (1-donor)).count 2 == 0 do
    throw (IO.userError "missing asymmetric custody")
  lost 2
  let x ← notify 2 1 ((← game 0).count 2)
  x.upload
  x.report
  decide 2
  x.download
  for i in [0,1] do
    advance i 80
    unless (← game i).count 2 == 510 do throw (IO.userError "short repair")

/-- An ACK does not unblock lockstep; actual inputs do. -/
def lockstep : Run Unit := do
  delay 0 2
  advance 0 11
  advance 0 12
  send 0 [1]
  advance 1 21
  send 1 [0]
  advance 0 13
  advance 0 14
  send 0 [1]
  advance 1 22
  send 1 [0]
  advance 0 15

/-- Both receivers have 11. A can receive two pads and a press in one
    upload. B alone can receive at most two fresh records per shortcut.
    Keep both directions, and use the same predecessor for the repair. -/
def delayedRepair (donor : Nat) : Run Unit := do
  advance 2 11
  send 2 [0,1]
  act "send:0:?2 send:1:?2"
  delay 2 (if donor == 0 then 2 else 1)
  advance 2 22
  send 2 [donor]
  let expected := if donor == 0 then #[11,7,7,22] else #[11,7,22]
  unless (← game 2).inputs == expected do throw (IO.userError "wrong padded inputs")
  lost 2
  let x ← notify 2 1 ((← game 0).count 2)
  x.upload
  x.report
  decide 2
  x.download
  for _ in [:6] do
    for i in [0,1] do
      advance i (i+1)
      send i [1-i]
  for i in [0,1] do
    unless (← game i).published ≥ 5 do throw (IO.userError "missing padded history or departure")

/-- Queue both Stops before either report. The first report commits D
    immediately, even with B's report still outstanding on the same link. -/
def queuedStops : Run Unit := do
  for k in [:3] do
    advance 2 (11+k)
    send 2 [3]
  advance 3 42
  send 3 [0]
  lost 2
  lost 3
  let d ← notify 2 1 0
  let b ← notify 3 1 1
  d.report
  decide 2
  b.report
  decide 3
  d.download
  b.download
  for _ in [:3] do
    for i in [0,1] do
      advance i (i+1)
      send i [1-i]
  for i in [0,1] do
    events i
    unless (← game i).published ≥ 2 do throw (IO.userError "stalled after queued stops")

/-- Two predictions turn out to be right. Leave both reports queued until
    the worker has executed a third snapshot with a different checksum. -/
def emptyConfirmation : Run Unit := do
  advance 1 21 true 3
  send 1 [0]
  advance 0 0 true 3
  send 0 [1]
  advance 1 22 true 29
  send 1 [0]
  advance 0 0 true 29
  send 0 [1]
  advance 1 23 true 43
  reportChecksum 1 1
  reportChecksum 1 2
  empty 1 0
  events 0

/-- The result at snapshot 1 depends on whether the prediction matched.
    Distinguish the first result (3), the corrected version (17) and the
    next snapshot (29), even when a single batch executes both steps. -/
def checksumVersion (mismatch : Bool) : Run Unit := do
  advance 1 21 true 3
  empty 1 0
  send 1 [0]
  ask 0 (if mismatch then 11 else 0)
  send 0 [1]
  ask 1 22
  if mismatch then finish 1 17 (more := [29]) else finish 1 29
  reportChecksum 1 1
  empty 1 0
  finish 0 (if mismatch then 17 else 3)
  events 0
  send 1 [0]
  advance 0 0 true 29
  send 0 [1]
  advance 1 23 true 43
  reportChecksum 1 2
  empty 1 0
  events 0

/-- New checksums must not be blocked by membership, and a removed
    sender's ahead report cannot stand in for the remaining peer. -/
def checksumSeal : Run Unit := do
  for i in [0,2,1] do
    advance i (i+1) true i
    send i ([0,1,2].erase i)
  transfer 1 0 "checksum:1:1"
  advance 2 9 true 2
  transfer 2 0 "checksum:1:2"
  -- Compare the two guests while both are live. When the host catches
  -- up, only the other survivor's report should still be eligible.
  events 0 "1:1=1:2=2,"
  lost 2
  let x ← notify 2 1 1
  x.report
  decide 2
  x.download
  advance 1 7 true 1
  advance 0 8
  events 0 "1:0=0:1=1,"
  empty 1 0

/-- The writer stays blocked across 131 settled snapshots. -/
def checksums : Run Unit := do
  for k in [:131] do
    advance 0 1 (k == 130)
    send 0 [1]
    advance 1 2 (k == 130) 1
    send 1 [0]
  advance 0 1
  for tick in [4:132] do
    transfer 1 0 s!"checksum:{tick}:1"
    events 0 s!"{tick}:0=0:1=1,"
  empty 1 0

def exitGuest (kick : Bool) : Run Unit := do
  advance 2 11
  send 2 [] [0,1]
  if kick then
    act "kick:0:2 repeat-kick:0:2"
    events 0 "Kicked2,"
    transfer 0 2 "kicked"
    events 2 "kicked,"
  else
    act "leave:2 leave:2"
    transfer 2 0 "leave:1"
    events 0 "Left2,"
    events 2
  act "late:2:0 lost:0:2 packet:2:1"
  events 0
  accept 1 2 1
  let x ← notify 2 1 0 (if kick then "Kicked" else "Left")
  x.upload
  x.report
  decide 2
  x.download
  for _ in [:6] do
    for i in [0,1] do
      advance i (1+i)
      send i [1-i]

def shutdown : Run Unit := do
  ask 1 3
  act "kick:0:2 leave:0"
  events 0 "Kicked2,end,"
  transfer 0 1 "end"
  events 1 "end,"
  transfer 0 2 "kicked"
  events 2 "kicked,"
  finish 1
  act "lost:1:0 quiet:1"
  events 1

/-- The first packet is valid except for an extra truncated record. It
    must not install the piggyback ACK, publish a prefix or change contact. -/
def malformed : Run Unit := do
  advance 0 9
  send 0 [41]
  delay 41 2
  advance 41 23
  send 41 [] [0]
  act "malformed:41:0"
  observe "drain:0" "facts:"
  observe "stats:0:41" "0:0:1"
  act "packet:41:0"
  accept 0 41 3
  observe "stats:0:41" "3:1:0"
  advance 0 17

/-- A maximal speculation burst followed by repeated attempts consumes
    exactly one additional sample. Timer service and membership stay live. -/
def stalled : Run Unit := do
  for k in [:11] do advance 0 (10+k)
  unless (← game 0).history.length == 8 && (← game 0).sampled == 9 do
    throw (IO.userError "prediction or retry bound")
  act "send:0 timer:0:1000"
  send 0 [1]
  advance 1 23
  send 1 [0]
  advance 0 25
  lost 1
  decide 1
  for k in [:132] do advance 0 30 (k == 0 || k == 131)
  inspect 0
  events 0
  act "quiet:0"

/-- The host can be behind in simulation while the guest deliberately
    replays a longer history than its prediction window. Network finality
    still includes the true press inside the replay window. -/
def replayChecks : Run Unit := do
  advance 2 9
  send 2 [1]
  advance 0 10
  send 0 [1]
  advance 1 11
  send 1 [0]
  transfer 1 0 "checksum:1:0"
  lost 2
  let x ← notify 2 1 0
  x.upload
  x.report
  decide 2
  x.download
  advance 0 12
  send 0 [1]
  advance 1 13
  transfer 1 0 "checksum:2:0"
  empty 1 0
  events 0

/-- A burst of delayed assignments must not advance the probe clock.
    The network protocol learns of completed ticks only through the outbox. -/
def probes : Run Unit := do
  delay 0 7
  ask 0 42
  act "timer:0:1000"
  observe "probe:0:1" "0,"
  finish 0 0 false
  act "timer:0:2000"
  observe "probe:0:1" "0,"
  applyOutbox 0
  act "timer:0:3000"
  observe "probe:0:1" "1,"
  observe "stats:0:1" "0:0:8"

def sparse : Run Unit := do
  for k in [:5] do
    advance 0 (11+k)
    send 0 [1]
    advance 1 (21+k)
    send 1 [0]
    if (k+1) % 2 == 0 then transfer 1 0 s!"checksum:{k+1}:0"
    empty 1 0
    events 0

def all (out : IO.FS.Handle) : IO Unit := do
  for donor in [0,1] do
    run out s!"unequal-{donor}" [0,1,2] (unequal donor)
    -- Two distinct large deltas cannot share a 64-byte shortcut. Keep the
    -- varying values and also exercise a small packet with identical pads.
    run out s!"window-{donor}" [0,1,2] (window donor) (fun _ => 127) 64
    run out s!"ramp-{donor}" [0,1,2] (window donor true) (fun _ => 127) 96
    run out s!"compact-{donor}" [0,1,2] (window donor true true) (fun _ => 127) 64
    run out s!"two-{donor}" [0,1,2,3] (simultaneous donor true)
  for copied in [:4] do
    for other in [:3] do
      for early in [false,true] do
        run out s!"loss-{copied}-{other}-{early}" [0,1,2,3] (interrupted copied other early)
  run out "late-data" [0,1,2,3] (simultaneous 1 false)
  run out "download" [0,1,2,3] (duringDownload true)
  run out "queued-download" [0,1,2,3] (duringDownload false)
  run out "queued-stops" [0,1,2,3] queuedStops
  run out "delay-repair" [0,1,2] (delayedRepair 1)
  run out "delay-download" [0,1,2] (delayedRepair 0)
  run out "stale" [0,1,2] stale
  run out "deliberate" [0,1,2] (unequal 1) (fun i => if i == 1 then 1 else 8)
    (replay := fun i => if i == 1 then 4 else 0)
  for both in [false,true] do
    run out s!"deferred-{both}" [0,1] (deferredAck both) (fun _ => 1)
    run out s!"held-{both}" [0,1] (held both)
    run out s!"exit-{both}" [0,1,2] (exitGuest both)
  run out "held-ack" [0,1] heldAck (fun _ => 1) 64
  run out "lockstep" [0,1] lockstep (fun _ => 0)
  run out "empty" [0,1] emptyConfirmation (fun _ => 1) (checks := 1)
  run out "matching" [0,1] (checksumVersion false) (fun _ => 1) (checks := 1)
  run out "corrected" [0,1] (checksumVersion true) (fun _ => 1) (checks := 1)
  run out "checksums" [0,1] checksums (checks := 1)
  run out "sealed-checksum" [0,1,2] checksumSeal (checks := 1)
  run out "probes" [0,1] probes
  run out "sparse" [0,1] sparse (checks := 2)
  run out "malformed" [0,41] malformed
  run out "stalled" [0,1] stalled
  run out "replay-checks" [0,1,2] replayChecks (fun _ => 1) (checks := 1) (replay := fun i => if i == 1 then 3 else 0)
  run out "shutdown" [0,1,2] shutdown

end Directed
