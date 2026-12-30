import Boundary
import Concurrent
import Zero

open JoinTrace

-- Keep the directed boundary cases at both depths. The longer run also
-- varies replay distance, entry timing and the duration of a lost period.
def main (args : List String) : IO Unit := do
  let [file,depth] := args | throw (IO.userError "expected file and depth")
  unless depth == "1" || depth == "2" do throw (IO.userError "bad depth")
  let long := depth == "2"
  Zero.run
  IO.FS.withFile file .write fun out => do
    for ticks in (if long then [1,2,4] else [2]) do
      for lead in (if long then [0,1,2,4] else [0,2]) do
        for (pad,target) in [(0,0),(1,1),(1,3)] do
          for first in [false,true] do
            run out s!"catch-{ticks}-{lead}-{pad}-{target}-{first}" [0] (catching lead pad target ticks first)
    for b in [true,false] do
      run out s!"checksum-{b}" [0] (checksum b) 2
      run out s!"cancel-{b}" [0] (cancellation b) 0 3
      run out s!"concurrent-{b}" [0] (concurrent b)
      run out s!"donate-{b}" [0,1] (donation b)
      run out s!"delayed-{b}" [0,1] (delayed b)
      for first in [true,false] do run out s!"return-{b}-{first}" [0,7] (returning b first)
    run out "rearm" [0] rearm
    run out "retry" [0] retry
    run out "limit" [0] limit 0 1024 127
    run out "disposable" [0,1] disposable
    run out "unresolved" [0,1] unresolved
    for pad in [0,2] do run out s!"lock-{pad}" [0] (lockstep pad) 0 1024 0
    for expiry in [false,true] do
      let paths := Zero.paths expiry {} (if expiry then 8 else 7)
      unless paths.length == (if expiry then 67 else 21) do throw (IO.userError "missing zero orders")
      for (path,index) in paths.zipIdx do
        for pad in (if long then [0,1,2,3] else [0,2]) do
          for queued in (if expiry then [false] else [false,true]) do
            run out s!"zero-{expiry}-{index}-{pad}-{queued}" [0,1] (zero pad expiry queued path)
    -- Only the missing decision distinguishes the predicted tick 1 from
    -- the actual one. Even an empty period starting at 2 must restore 1.
    run out "lead-correction" [0,1] (zero 0 false false
      [.won,.stop,.report,.receive,.commit,.release,.packet] 1)
    run out "connected-expiry" [0,1] connectedExpiry
    run out "original-donor" [0,1] originalDonor
    for copyFirst in [false,true] do
      run out s!"notice-copy-first-{copyFirst}" [0,1] (noticeRace copyFirst)
    run out "marker-donation" [0,1] markerDonation
    run out "held-before-won" [0,1] (heldDonor .beforeWon)
    run out "held-after-won" [0,1] (heldDonor .afterWon)
    run out "held-after-stop" [0,1] (heldDonor .afterStop)
    run out "future-unstarted" [0] (futureSource .none)
    run out "future-before-echo" [0] (futureSource .beforeEcho)
    run out "future-after-echo" [0] (futureSource .afterEcho)
  IO.println "Checked admission schedules"
