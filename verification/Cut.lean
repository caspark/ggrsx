import Causal

/- Separate the intersection of possible cuts from actual service. A range
   alone doesn't establish readiness. See Handover for the history, reorder
   and ACK steps, Overlap for the empty future route, and Causal for what
   can be released after the winning announcement. -/
namespace Cut

structure Source where
  origin : Nat
  -- Oldest retained original, even after ordinary ACK retirement.
  oldest : Nat
  assigned : Nat
  announced : Bool := false
  deriving Repr

def Source.begin (x : Source) (h : Nat) := max h x.origin

def Source.empty (x : Source) (h : Nat) : Bool := x.announced && x.origin ≥ h && x.assigned == x.origin

def Source.available (x : Source) (h : Nat) : Bool :=
  x.oldest ≤ x.begin h && (x.empty h || x.assigned > x.begin h)

-- 'written' includes credited history in flight. Replacing a round never
-- rewinds that cursor. Only completed confirmed work can extend the ceiling.
def cuts (written confirmed : Nat) (sources : List Source) :=
  (List.range (confirmed+1)).filter fun h => written ≤ h && sources.all (·.available h)

structure Evidence where
  source : Source
  echo : Bool
  sent : Nat
  received : Nat
  ack : Option Nat
  deriving Repr

def floor (h capacity : Nat) (v : Evidence) : Option Nat := do
  guard (v.source.available h)
  let first := v.source.begin h
  guard (first ≤ v.received && v.received ≤ v.sent && v.sent ≤ v.source.assigned)
  let verified ← if v.source.empty h then do
    guard (v.echo && v.ack.isNone)
    pure first
  else do
    let n ← v.ack
    guard (first < n && n ≤ v.received)
    pure n
  -- A vote may be below a future origin. It is a deadline bound, not an
  -- instruction to move the sender's retransmit cursor backwards.
  let c := min verified (h+255)
  guard (c + 510 ≤ h + capacity)
  return c

def latest (c span : Nat) := min (c+255-span) (4294967295-span-1)

def deadline (h capacity lead pad : Nat) (routes : List Evidence) : Option Nat := do
  let floors ← routes.mapM (floor h capacity)
  let c ← floors.min?
  guard (lead+pad ≤ 255 && pad ≤ 127)
  return latest c (lead+pad)

-- Before D can transmit, X encodes a zero reverse receipt. Once D's first
-- real tick F is fixed, those bytes are worth exactly the logical origin.
-- This interpretation neither claims delivery nor advances past F.
def atOrigin (f : Nat) (p : Causal.Packet) := {p with receipt := max p.receipt f}

-- At marker issue, A may have just filled a whole delay group. Another X
-- either has only an earlier virtual origin or used an authority prefix
-- that still excludes t. Include the sample on a first stalled attempt.
inductive Prior (t issued : Nat) : Prop where
  | fill (size : Nat) (bound : size ≤ 128) (group : issued = t+size)
  | virtual (earlier span : Nat) (order : earlier < t) (bound : span ≤ 255)
      (empty : issued = earlier+span)
  | dependent (seen tip delay : Nat) (unseen : seen ≤ t) (prediction : tip ≤ seen+127)
      (bound : delay ≤ 127) (worker : issued = tip+delay+1)

-- 'verified' is the sender's real cumulative ACK, or its unstarted origin.
-- The minimum of all votes is at most this sender's clipped vote. A winning
-- marker therefore meets the start budget even if the vote was old, and
-- all output before the first reverse receipt fits the bootstrap window.
theorem bridge (H origin verified current r sent applied issued c t span : Nat)
    (old : List Causal.Packet) (cut : H ≤ origin ∧ origin ≤ verified)
    (live : verified ≤ current ∧ current ≤ r ∧ r ≤ sent ∧ sent ≤ applied ∧ applied ≤ issued)
    (vote : c ≤ min verified (H+255)) (lead : span ≤ 255) (slot : t ≤ latest c span)
    (before : Prior t issued)
    (packets : ∀ p ∈ old, origin ≤ p.first ∧ p.first < p.stop ∧ p.stop ≤ applied ∧ p.receipt = 0) :
    Causal.Safe (Causal.initial origin current r sent applied issued (t+span)
      (old.map (atOrigin (t+span)))) ∧ issued ≤ H+765 ∧ t+span < 4294967295 := by
  unfold latest at slot
  have bound : issued ≤ t+255 := by cases before <;> omega
  refine ⟨Causal.start _ _ _ _ _ _ _ t t span _ (by omega) (by omega) (by omega) rfl
    (.inl bound) ?_, by omega, by omega⟩
  intro p hp
  obtain ⟨q,hq,rfl⟩ := List.mem_map.mp hp
  obtain ⟨a,b,d,e⟩ := packets q hq
  exact ⟨a,b,d,by simp [atOrigin,e]⟩

#print axioms bridge

def require (condition : Bool) (what : String) : IO Unit :=
  unless condition do throw (IO.userError what)

def intersection : IO Unit := do
  let active : Source := ⟨0,90,100,false⟩
  let future : Source := ⟨120,120,120,true⟩
  let cold : Source := ⟨0,100,104,false⟩
  let warm := {cold with oldest := 99}
  require (cuts 99 100 [active,future,warm] == [99]) "missing feasible seam"
  require ((cuts 100 100 [active,future,warm]).isEmpty) "rewound writer"
  require ((cuts 99 100 [active,future,cold]).isEmpty) "no common seam"
  require (cuts 99 100 [cold] == [100] && cuts 99 100 [active] == [99]) "individual feasibility"
  let mut cases := 0
  for a in [99,100,101,102] do
    for b in [99,100,101,102] do
      for x in [102,103,104] do
        for y in [102,103,104] do
          let valid := cuts 99 102 [⟨0,a,x,false⟩,⟨0,b,y,false⟩,future]
          let lower := max a b
          let upper := min 102 ((min x y)-1)
          require (valid == List.range' lower (upper+1-lower)) "cut intersection"
          cases := cases+1
  require (cases == 144) "missing cuts"
  IO.println s!"{cases} intersections; disjoint cuts 99/100, warm tail restores 99"

def limits : IO Unit := do
  let future : Evidence := ⟨⟨1200,1200,1200,true⟩,true,1200,1200,none⟩
  let a : Evidence := ⟨⟨0,900,1001,false⟩,false,1001,1001,some 1001⟩
  let x : Evidence := ⟨⟨0,900,1002,false⟩,false,1002,1001,some 1000⟩
  let far : Evidence := ⟨⟨1300,1300,1300,true⟩,true,1300,1300,none⟩
  require (floor 1000 765 far == some 1255 && floor 1000 764 far == none) "capped virtual origin"
  let burst : Evidence := ⟨⟨0,900,1300,false⟩,false,1300,1300,some 1300⟩
  require (floor 1000 765 burst == some 1255) "capped direct ACK"
  require (deadline 1000 765 128 127 [a,future] == some 1001) "fresh receipt unusable at K=255"
  require ((deadline 1000 510 128 127 [a,future]).isNone) "unreserved replay backlog"
  for bad in [{future with echo := false},{a with ack := none},{a with ack := some 1002},
      {x with received := 1002, sent := 1001},{x with source.oldest := 1000},
      {x with ack := some 1002}] do
    require ((deadline 999 765 27 3 [a,bad]).isNone) "unverified route"
  let mut cases := 0
  for pad in [:128] do
    for lead in [:(256-pad)] do
      let some t := deadline 999 765 lead pad [future,a,x] | throw (IO.userError "no deadline")
      let stop := t + lead + pad + 127 + 127 + 1
      require (stop-1000 == 510 && stop+1-1000 == 511) "wrong limiting sender"
      cases := cases+1
  require (cases == 24640) "missing deadlines"
  IO.println s!"{cases} lead/prefix budgets: last slot 510, next 511; K=255 needs a fresh floor"

-- Detect attempts to move a frozen consumer's ceiling by its own receipts.
-- The rolling sender tail must also have stayed warm across ordinary ACKs.
def rolling : IO Unit := do
  let mut accepted := 1000
  let mut oldest := 1000
  let mut wrong := 1000
  for applied in [1001:1512] do
    oldest := max oldest (applied-510)
    if applied ≤ 1000+510 then accepted := applied
    if applied ≤ wrong+510 then wrong := applied
    require (applied > 1510 || oldest ≤ 1000) "premature retry eviction"
  require (oldest == 1001 && accepted == 1510 && wrong == 1511) "moving ceiling"
  -- Once the receiver has used a direct record through 1001, losing the
  -- reverse receipt on a held response is indistinguishable from crediting
  -- archive-only progress. Either permits the same one-record overflow.
  let issue := fun seen : Nat => seen+127+127+1
  let sent := issue (issue 1001)
  require (sent-1001 == 510 && sent-1000 == 511) "missing piggyback counterexample"
  let markerStop := 1225+128
  require (markerStop > 1000+255 && markerStop ≤ accepted) "marker burst gate"
  IO.println "rolling tail and frozen credit diverge at 1511; missing reverse receipt costs one record"

def run : IO Unit := do
  intersection
  limits
  rolling

end Cut
