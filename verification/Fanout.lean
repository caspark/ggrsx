import Trace

/- Alice (0) and Bob (1) must agree about Charlie's last press (2).
   The physical legs are distinct: a relay only exists after Alice accepts
   the upload. A direct copy may beat *both* hops. A lost route doesn't
   recall any bytes already handed to transport. -/
namespace Fanout

inductive Action where
  | upload | direct | relay | loss | stop
  deriving BEq, Repr

-- Only runs of length one are needed to decide custody here. Report,
-- donation, download and continued simulation follow every ordering.
structure State where
  upload : Bool := true
  direct : Bool := false
  relay : Bool := false
  lost : Bool := false
  sealed : Bool := false
  a : Bool := false
  b : Bool := false
  deriving BEq, Repr, Inhabited

def moves (s : State) : List (Action × State) := Id.run do
  let mut out := []
  if s.upload then
    out := (.upload,{s with upload := false,a := !s.lost,relay := !s.lost}) :: out
  if s.direct then out := (.direct,{s with direct := false,b := s.b || !s.sealed}) :: out
  if s.relay then out := (.relay,{s with relay := false,b := s.b || !s.sealed}) :: out
  if !s.lost then out := (.loss,{s with lost := true}) :: out
  else if !s.sealed then out := (.stop,{s with sealed := true}) :: out
  return out

-- Each upload can create at most one relay. Charge for both up front,
-- and fail rather than silently truncating any unfinished branch.
def remaining (s : State) := 2*s.upload.toNat + s.direct.toNat + s.relay.toNat +
  (!s.lost).toNat + (!s.sealed).toNat

def paths (s : State) : Nat → IO (List (List Action))
  | 0 => do
    unless remaining s == 0 && (moves s).isEmpty do throw (IO.userError "unfinished fanout")
    return [[]]
  | n+1 => do
    if (moves s).isEmpty then
      unless remaining s == 0 do throw (IO.userError "blocked fanout")
      return [[]]
    let mut result := []
    for (a,t) in moves s do
      unless remaining t < remaining s do throw (IO.userError "nondecreasing fanout")
      result := result ++ (← paths t n).map (a :: ·)
    return result

open Trace

-- Capture every physical packet on this poll. No packet reconstruction,
-- no sorting within a link, and no assumption about order across links.
def capture (i : Nat) (destinations : List Nat) :=
  observe s!"capture:{i}" ("hops:" ++ String.join (destinations.map fun d => s!"{d},"))

def hop (i j : Nat) (contact := true) := observe s!"deliver:{i}:{j}" (toString contact)

def check (ok : Bool) (reason : String) : Run Unit := do
  unless ok do throw (IO.userError reason)

def exchange (i j button tick : Nat) : Run Unit := do
  advance i button
  capture i [j]
  hop i j
  accept j i (tick+1)
  capture j [i]
  hop j i
  events i
  events j

def race (shortcut : Bool) (path : List Action) : Run Unit := do
  if shortcut then observe "shortcut:2:1:true" "true"
  advance 2 71
  capture 2 (if shortcut then [0,1] else [0])
  let mut s : State := {direct := shortcut}
  for action in path do
    let some (_,t) := (moves s).find? (·.1 == action)
      | throw (IO.userError "unavailable physical leg")
    match action with
    | .upload =>
      hop 2 0 (!s.lost)
      accept 0 2 t.a.toNat
      if t.a then
        -- Neither survivor has asked for a simulation step. Alice still
        -- owes both the relay and a receipt to the source immediately.
        capture 0 [1,2]
        hop 0 2
        observe "stats:2:0" "0:1:0"
      else act "quiet:0"
    | .relay | .direct =>
      hop (if action == .relay then 0 else 2) 1 (!s.sealed)
      accept 1 2 t.b.toNat
      if !s.sealed then
        -- Direct and relay receipts both go to Alice, never Charlie.
        -- In particular, an early Have must not advance Alice's decoder.
        observe "batch:1" "0:2:a3/1"
        if s.lost then act "drop:1:0"
        else
          hop 1 0
          accept 0 2 s.a.toNat
          observe "stats:0:2" s!"{s.a.toNat}:0:0"
          act "quiet:0"
      else act "quiet:1"
    | .loss => lost 2
    | .stop => discard (notify 2 1 s.a.toNat)
    check (!(s.lost && t.a != s.a) && !(s.sealed && t.b != s.b)) "extended sealed stream"
    check (shortcut || !t.b || t.a) "relay without custody"
    events 0
    events 1
    s := t
  check ((moves s).isEmpty && s.sealed) "incomplete transport order"
  let x : Exchange := ⟨2,1,s.a.toNat,s.b.toNat⟩
  x.upload
  x.report
  decide 2
  x.download
  let endTick := (s.a || s.b).toNat
  for i in [0,1] do
    check ((← game i).ends[2]? == some endTick) "lost accepted command"
  -- See both the command and its end, even when closure occurred at zero.
  for tick in [:3] do
    exchange 0 1 (11+tick) tick
    exchange 1 0 (21+tick) tick
  let a ← game 0
  let b ← game 1
  check (min a.published b.published ≥ 2 && a.history.take 2 == b.history.take 2) "survivor divergence"

-- Same poll/deliver interpreter with no forwarding: a positive control on
-- the host pair, including an actual correction to the first prediction.
def pair : Run Unit := do
  for tick in [:3] do
    exchange 0 1 (11+tick) tick
    exchange 1 0 (21+tick) tick

-- The mandatory upload can finish and be acknowledged before transport
-- asks for the optional copy. The sender must retain the entire opening
-- pass, not merely its two newest records. Withhold Alice's relay until
-- all 128 original records have actually decoded at Bob.
def opening : Run Unit := do
  observe "shortcut:2:1:true" "true"
  delay 2 127
  advance 2 71
  let frames := String.join (List.replicate 128 ".")
  observe "udp:2" s!"0:3:i3/0/0/{frames}"
  hop 2 0
  accept 0 2 128
  observe "batch:0" s!"1:2:c3/0/{frames};2:3:a3/128"
  hop 0 2
  observe "stats:2:0" "0:128:0"
  observe "udp:2" s!"1:3:c3/0/{frames}"
  hop 2 1
  accept 1 2 128
  hop 0 1
  accept 1 2 128
  observe "batch:1" "0:2:a3/128"
  hop 1 0
  act "quiet:2 quiet:0"
  for i in [0,1,2] do events i

end Fanout

open Fanout

def main (args : List String) : IO Unit := do
  let [file] := args | throw (IO.userError "expected schedule file")
  IO.FS.withFile file .write fun out => do
    Trace.run out "primary" [0,1] pair
    Trace.run out "opening" [0,1,2] opening (shortcuts := false)
    for shortcut in [false,true] do
      let orders ← paths {direct := shortcut} 5
      let mut ends := []
      for (path,index) in orders.zipIdx do
        let mut s : State := {direct := shortcut}
        for action in path do
          let some (_,t) := (moves s).find? (·.1 == action) | throw (IO.userError "invalid order")
          s := t
        let counts := (s.a,s.b)
        if !ends.contains counts then
          ends := counts :: ends
          IO.println s!"shortcut={shortcut} {counts}: {repr path}"
        Trace.run out s!"race-{shortcut}-{index}" [0,1,2] (race shortcut path) (shortcuts := false)
      unless ends.length == (if shortcut then 4 else 3) do throw (IO.userError "missing custody outcome")
      IO.println s!"shortcut={shortcut}: {orders.length} physical orders"
