import Assignment
import Causal
import Commit
import Credit
import Cut
import Entry
import Handover
import Lifetime
import Overlap
import Replay
import Seed

-- Each graph uses an independent abstraction. Do not add their state counts
-- and report them as a search of the full multiplayer state machine.
def main : IO Unit := do
  Cut.run
  Credit.run
  Handover.run
  Seed.run
  Preparation.run
  Overlap.run
  Assignment.run
  Admission.run
  Admission.lateDecision
  Replay.run
  Entry.run
  IO.println "Checked admission projections"
