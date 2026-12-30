import Zero

/- Replay readiness, a current round-trip to the incumbent and the
   learner's actual receipts are three different facts. A cannot commit
   until all three hold. Exercise all FIFO interleavings, including when
   D's two original streams require separate physical datagrams. -/
namespace Trial

inductive Leg where
  | ready | probe | echo | download | receipt
  deriving BEq, Repr

structure State where
  replayed : Bool := false
  challenged : Bool := false
  echoed : Bool := false
  received : Nat := 0
  returned : Nat := 0
  deriving Inhabited, Repr

def State.ready (s : State) (packets : Nat) := s.replayed && s.echoed && s.returned == packets

def moves (n : Nat) (s : State) : List (Leg × State) := Id.run do
  let mut result := []
  if !s.replayed then result := (.ready,{s with replayed := true}) :: result
  if !s.challenged then result := (.probe,{s with challenged := true}) :: result
  else if !s.echoed then result := (.echo,{s with echoed := true}) :: result
  if s.received < n then result := (.download,{s with received := s.received+1}) :: result
  if s.returned < s.received then result := (.receipt,{s with returned := s.returned+1}) :: result
  return result

-- Exactly one of Ready, two challenge legs or 2*n data/receipt legs is
-- consumed per step. Retain incomplete leaves so check fails on them.
def orders (n : Nat) (s : State) : Nat → List (List Leg)
  | 0 => [[]]
  | fuel+1 => if (moves n s).isEmpty then [[]] else
      (moves n s).flatMap fun (a,t) => (orders n t fuel).map (a :: ·)

open JoinTrace

def check (n : Nat) (path : List Leg) (slack := false) : Run Unit := do
  let o ← prepare 2 (if slack then 0 else 255) 0
  restored o
  pair 1 0
  let round : Round := ⟨o,1,0⟩
  let a ← source 0
  let b ← source 1
  round.sourceControl b
  round.sourceControl a
  round.armed
  shortcut 1 2 false
  -- Armed starts host distribution. Hold the real Ready on its ordered
  -- link while trial datagrams and the incumbent challenge can overtake it.
  observe "take:2:0" "ready:1"
  act "empty:0:2"
  route 0 2 "Preparing"
  let separator := if n == 1 then "+" else ";2:3:"
  observe "batch:0" s!"1:2:probe:1;2:3:t1/1/0/.{separator}t1/2/0/."
  let mut s : State := {}
  for leg in path do
    let some (_,t) := (moves n s).find? (·.1 == leg) | throw (IO.userError "unavailable trial leg")
    match leg with
    | .ready => act "receive:2:0"
    | .probe =>
      deliver 0 1
      observe "udp:1" "0:2:echo:1:false"
    | .echo => deliver 1 0
    | .download =>
      deliver 0 2
      let receipt := if n == 1 then "r1/1/1+r1/2/1" else s!"r1/{t.received}/1"
      observe "udp:2" s!"0:3:{receipt}"
    | .receipt => deliver 2 0
    drain 2
    events 2
    if !t.ready n then
      act "empty:0:1 empty:0:2"
      route 0 2 "Preparing"
      drain 0
      shortcut 1 2 false
    s := t
  require (s.ready n && s.received == n) "incomplete round"
  if slack then
    round.promote 1
    round.win (some 1)
    act "receive:0:1"
    round.notice
    live 2
    let x ← inputs 2 a 0 1
    let y ← inputs 2 b 0 1
    drain 2 ("live," ++ x ++ y)
    return
  -- Queue the assignment before the final reliable poll. This ensures
  -- the slot expires without a marker, then checks recovery and five rows.
  advance 0 0 0 false
  round.win
  round.win (some 1)
  expireQueued round

end Trial

open Trial

def main (args : List String) : IO Unit := do
  let [file] := args | throw (IO.userError "expected schedule file")
  IO.FS.withFile file .write fun out => do
    for n in [1,2] do
      let paths := orders n {} (3+2*n)
      unless paths.length == (if n == 1 then 30 else 210) do throw (IO.userError "missing trial orders")
      for (path,index) in paths.zipIdx do
        JoinTrace.run out s!"trial-{n}-{index}" [0,1] (check n path) (bytes := if n == 1 then 1200 else 64)
      IO.println s!"trial packets={n}: {paths.length} physical orders"
    -- With span 255 a missing receipt also makes the deadline too early.
    -- Leave slack so only the missing B receipt can prevent commitment.
    JoinTrace.run out "missing-forwarded" [0,1] (check 2
      [.ready,.probe,.echo,.download,.receipt,.download,.receipt] true) (bytes := 64)
    for mismatch in [false,true] do
      JoinTrace.run out s!"overlap-{mismatch}" [0] (JoinTrace.checksum mismatch true) 2
    IO.println "Checked overlapping replay checksum and trial receipt"
