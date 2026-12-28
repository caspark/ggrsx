import Recovery

/- Finite protocol experiments. Each search keeps a shortest path to every
   distinct state. The bound is on the data, not the number of schedules. -/
namespace Split

abbrev Moves (α : Type) := List (String × α)

def search {α : Type} [BEq α] [Hashable α] [Repr α] [Inhabited α] (name : String)
    (start : α) (next : α → Moves α) (safe : α → α → Bool)
    (witnesses : List (String × (α → Bool))) (noStutter := false) : IO Unit := do
  let mut seen := ({} : Std.HashSet α).insert start
  let mut todo := #[(start, "")]
  let mut outstanding := witnesses
  let mut edges := 0
  let mut index := 0
  unless safe start start do throw <| IO.userError s!"{name}: bad start"
  while index < todo.size do
    let (s, path) := todo[index]!
    index := index + 1
    for (label, test) in outstanding do
      if test s then IO.println s!"{name}: {label}:{path}"
    outstanding := outstanding.filter fun w => !w.2 s
    for (action, t) in next s do
      edges := edges + 1
      if noStutter && s == t then throw <| IO.userError s!"stutter {path} {action}"
      unless safe s t do
        throw <| IO.userError s!"{name}:{path} {action}\n{repr s}\n→ {repr t}"
      unless seen.contains t do
        seen := seen.insert t
        todo := todo.push (t, path ++ " " ++ action)
  IO.println s!"{name}: {seen.size} states, {edges} edges"
  unless outstanding.isEmpty do throw <| IO.userError s!"missing {outstanding.map Prod.fst}"

/-- The guest stops at its own count. The host advances this guest's upload
    cursor even when another guest has supplied the same input. -/
structure Guest where
  count : Nat := 0
  stopped : Bool := false
  cursor : Nat := 0
  reported : Bool := false
  installed : Bool := false
  publications : List Nat := []
  deriving BEq, Hashable, Repr, Inhabited

def Guest.rank (g : Guest) :=
  g.count + g.cursor + g.stopped.toNat + g.reported.toNat + g.installed.toNat

inductive Source where
  | d | b
  deriving BEq, Hashable, Repr, Inhabited

inductive Control where
  | stop | upload | report | repair | commit
  deriving BEq, Hashable, Repr, Inhabited

/-- One ordered stream in each direction per guest, shared by both removals.
    Delivery includes the writer accepting the message. Each entry carries
    the source and a record index or exclusive count. -/
structure Link where
  down : List (Source × Control × Nat) := [(.d, .stop, 0)]
  up : List (Source × Control × Nat) := []
  deriving BEq, Hashable, Repr, Inhabited

def Link.reply (l : Link) (source : Source) (initial count : Nat) : Link :=
  let data := (List.range' initial (count - initial)).map fun k => (source, Control.upload, k)
  { l with up := l.up ++ data ++ [(source, .report, count)] }

def Link.download (l : Link) (source : Source) (count endTick : Nat) : Link :=
  let data := (List.range' count (endTick - count)).map fun k => (source, Control.repair, k)
  { l with down := l.down ++ data ++ [(source, .commit, endTick)] }

structure Removal where
  host : Nat := 0
  announced : Option Nat := none
  publications : List Nat := []
  decision : Option Nat := none
  c : Guest := {}
  deriving BEq, Hashable, Repr, Inhabited

/-- A has stopped D at zero. B already holds three D inputs. A has one B
    input and can lose B at any point. C can still receive up to two inputs
    from each source before the corresponding Stop. -/
structure Group where
  d : Removal := {}
  b : Removal := { host := 1 }
  donor : Guest := { count := 3 }
  linkB : Option Link := some {}
  linkC : Link := {}
  lostDuringRepair : Bool := false
  lostAfterFirstUpload : Bool := false
  deriving BEq, Hashable, Repr, Inhabited

/-- D applied two assignments. Both A and B have them. C may still be
    missing either or both when the Stop arrives. -/
def voluntary : Group :=
  let link : Link := { down := [(.d, .stop, 2)] }
  let announced := if Recovery.finalAt 2 (some 2) then some 2 else none
  { d := { host := 2, announced, publications := announced.toList },
    donor := { count := 2 }, linkB := some link, linkC := link }

/-- A report or loss that removes the last blocker fixes the end and queues
    every owed message before any other action can intervene. -/
def Group.commitReady (s : Group) : Group := Id.run do
  let mut t := s
  if s.d.decision.isNone && s.d.c.reported && (s.linkB.isNone || s.donor.reported) then
    t := { t with
      d.decision := some s.d.host
      d.publications := if s.d.announced.isSome then s.d.publications else s.d.publications ++ [s.d.host]
      linkC := t.linkC.download .d s.d.c.count s.d.host
      linkB := s.linkB.map (·.download .d s.donor.count s.d.host) }
  if s.b.decision.isNone && s.b.c.reported then
    t := { t with
      b.decision := some s.b.host
      b.publications := s.b.publications ++ [s.b.host]
      linkC := t.linkC.download .b s.b.c.count s.b.host }
  return t

def Group.loseB (s : Group) : Group :=
  -- Append Stop behind any transfers already owed to C, but before a
  -- download made possible by this loss, as the authority's writer does.
  Group.commitReady { s with
    linkB := none
    linkC.down := s.linkC.down ++ [(.b, .stop, s.b.host)]
    lostDuringRepair := s.d.decision.isSome && s.d.c.cursor < s.d.c.count && s.d.c.count < s.d.host
    lostAfterFirstUpload := s.donor.cursor == 1 && s.d.c.cursor == 0 }

/-- Only a FIFO head can move. A blocked writer on one link leaves the
    other link and the reverse direction independently schedulable. -/
def service (s : Group) (donor : Bool) (l : Link) (blockHead : Bool) : Moves Group := Id.run do
  let mut moves := []
  for down in [true, false] do
    let (source, msg, n) :: tail := (if down then l.down else l.up) | continue
    let removal := if source == .d then s.d else s.b
    let g := if donor then s.donor else removal.c
    let mut link := if down then { l with down := tail } else { l with up := tail }
    let mut guest := g
    let mut host := removal.host
    let mut action := ""
    match msg with
    | .stop =>
      if !down || g.stopped then continue
      guest := { g with stopped := true, cursor := n }
      if removal.announced.isSome && g.count == n then
        guest := { guest with publications := g.publications ++ [n] }
      link := link.reply source n g.count
      action := "stop"
    | .upload =>
      if down || n != g.cursor || n ≥ g.count || n > host || g.reported then continue
      action := if n < host then "duplicate" else "upload"
      host := max host (n+1)
      guest := { g with cursor := n+1 }
    | .report =>
      -- Negative control: make D's report depend on the later B report.
      if blockHead && source == .d && s.linkB.isNone && !s.b.c.reported then continue
      if down || n != g.count || n > g.cursor || g.reported then continue
      guest := { g with reported := true }
      action := "report"
    | .repair =>
      if !down || n != g.count || n ≥ host || !g.reported then continue
      guest := { g with count := n+1 }
      action := "repair"
    | .commit =>
      if !down || n != g.count || !g.reported then continue
      guest := { g with installed := true }
      if g.publications.isEmpty then guest := { guest with publications := [n] }
      action := "install"
    let t := if donor then { s with donor := guest, linkB := some link, d.host := host }
      else if source == .d then { s with d.c := guest, d.host := host, linkC := link }
      else { s with b.c := guest, b.host := host, linkC := link }
    let stream := if source == .d then "D/" else "B/"
    let peer := if donor then "B." else "C."
    let after := if msg == .report then t.commitReady else t
    moves := (stream ++ peer ++ action, after) :: moves
  return moves

def deliveries (blockHead : Bool) (s : Group) : Moves Group :=
  service s false s.linkC blockHead ++ (s.linkB.map (service s true · blockHead)).getD []

def groupMoves (blockHead : Bool) (s : Group) : Moves Group := Id.run do
  let mut moves := deliveries blockHead s
  if s.linkB.isSome then moves := ("loseB", s.loseB) :: moves
  if !s.d.c.stopped && s.d.c.count < 2 then
    moves := ("D/C.packet", { s with d.c.count := s.d.c.count+1 }) :: moves
  if !s.b.c.stopped && s.b.c.count < 2 then
    moves := ("B/C.packet", { s with b.c.count := s.b.c.count+1 }) :: moves
  return moves

def Group.complete (s : Group) :=
  s.d.c.installed && (if s.linkB.isSome then s.donor.installed else s.b.c.installed)

def Group.rank (s : Group) :=
  s.d.c.rank + s.b.c.rank + s.donor.rank + s.linkB.isNone.toNat +
    s.d.decision.isSome.toNat + s.b.decision.isSome.toNat

def validRemoval (r : Removal) (ready : Bool) (other : Nat) : Bool :=
  let copied := max other r.c.cursor
  r.host == copied && (!r.c.reported || r.c.count ≤ r.host) &&
    (!r.c.installed || r.decision == some r.c.count) &&
    r.decision == (if ready then some copied else none) &&
    r.publications == (if ready then [copied] else r.announced.toList)

/-- A repair that fills the last gap is not a Commit. Only a guest already
    caught up at Stop may publish before receiving that Commit. -/
def publicationSafe (old g : Guest) (announced : Option Nat) : Bool :=
  let atStop := !old.stopped && g.stopped && announced == some g.count
  let expected := if g.installed || atStop then [g.count] else old.publications
  g.publications == expected && g.publications.all (· == g.count)

def groupSafe (s t : Group) : Bool :=
  let ready := t.d.c.reported && (t.linkB.isNone || t.donor.reported)
  let initial := s.d.announced.getD 0
  (s == t || s.rank < t.rank) && validRemoval t.d ready (max initial t.donor.cursor) &&
    s.d.announced == t.d.announced && t.d.announced.all (· == t.d.host) &&
    (s.d.publications.isEmpty || t.d.publications == s.d.publications) &&
    publicationSafe s.d.c t.d.c s.d.announced && publicationSafe s.donor t.donor s.d.announced &&
    publicationSafe s.b.c t.b.c none &&
    validRemoval t.b t.b.c.reported 1 &&
    (!t.donor.reported || t.donor.count ≤ t.d.host) &&
    (!t.donor.installed || t.d.decision == some t.donor.count) &&
    (s.d.decision.isNone || t.d.decision == s.d.decision) &&
    (s.b.decision.isNone || t.b.decision == s.b.decision) &&
    (!t.b.c.stopped || t.d.c.stopped) &&
    (!(t.b.c.reported || t.b.c.cursor > 1) || t.d.c.reported) &&
    (!t.b.c.installed || t.d.c.installed) &&
    (!t.complete || (t.linkC.up.isEmpty && t.linkC.down.isEmpty &&
      t.linkB.all fun l => l.up.isEmpty && l.down.isEmpty)) &&
    (!(s.d.decision.isSome && s.linkB.isSome && t.linkB.isNone && !s.d.c.installed) ||
      t.linkC.down == s.linkC.down ++ [(.b, .stop, 1)])

def progress (blockHead : Bool) (s : Group) : Bool :=
  s.complete || !(deliveries blockHead s).isEmpty

/-- An immutable packet for each assigned input. Its ACK is the received
    count at creation, even if the packet takes a long time to arrive. -/
structure Endpoint where
  packets : List Nat := []
  received : Nat := 0
  ack : Nat := 0
  held : Bool := false
  deriving BEq, Hashable, Repr, Inhabited

structure Pair where
  a : Endpoint := {}
  b : Endpoint := {}
  deriving BEq, Hashable, Repr, Inhabited

def endpointMoves (dropHeld : Bool) (a b : Endpoint) : Moves Endpoint := Id.run do
  let mut moves := []
  -- Lockstep with no delay: each available tick allows another sample.
  if a.packets.length ≤ a.received && a.packets.length < 4 then
    moves := [("assign", { a with packets := a.packets ++ [a.received] })]
  if !a.held && a.received + 1 < b.packets.length then
    moves := ("hold", { a with held := true }) :: moves
  if let some ack := b.packets[a.received]? then
    let n := a.received + 1
    let nextAck := if a.held && !dropHeld then b.packets[n]?.getD ack else ack
    let received := if a.held then n+1 else n
    moves := ("receive", { a with received, ack := max a.ack nextAck, held := false }) :: moves
  return moves

def pairMoves (dropHeld : Bool) (s : Pair) : Moves Pair :=
  ((endpointMoves dropHeld s.a s.b).map fun (tag, a) => ("A." ++ tag, { s with a })) ++
  ((endpointMoves dropHeld s.b s.a).map fun (tag, b) => ("B." ++ tag, { s with b }))

def within (a b : Endpoint) : Bool :=
  a.ack ≤ b.received && a.packets.length ≤ b.received + 2 && a.packets.length ≤ a.ack + 2

structure Facts where
  count : Nat := 0
  ended : Bool := false
  deriving BEq, Hashable, Repr, Inhabited

inductive Frame where
  | press | prediction | left | absent
  deriving BEq, Hashable, Repr, Inhabited

def Facts.frame (v : Facts) (i : Nat) : Frame :=
  if i < v.count then .press else if !v.ended then .prediction
  else if i == v.count then .left else .absent

structure Game where
  net : Facts := {}
  sealedAt : Option Nat := none
  finalEnd : Option Nat := none
  view : Facts := {}
  issued : List Frame := []
  published : List Frame := []
  busy : Bool := false
  finishedStale : Bool := false
  deriving BEq, Hashable, Repr, Inhabited

/-- Vary the donor's prefix after stopping locally. The network protocol
    accepts one repair record at a time. A worker takes a snapshot of the inbox before issuing
    work, so even a newly issued batch can reflect older network facts. -/
def gameMoves (p : Nat) (s : Game) : Moves Game := Id.run do
  let mut moves := []
  if s.sealedAt.isNone then
    moves := [("stop", { s with sealedAt := some s.net.count })]
    if s.net.count < 2 then
      moves := ("packet", { s with net := ⟨s.net.count+1, false⟩ }) :: moves
  else
    moves := ("late", s) :: moves
    match s.finalEnd with
    | none =>
      for donor in [:3] do
        moves := (s!"donor{donor}", { s with finalEnd := some (max donor s.net.count) }) :: moves
    | some e =>
      if s.net.count < e then
        moves := ("repair", { s with net := ⟨s.net.count+1, false⟩ }) :: moves
      else if !s.net.ended then
        moves := ("commit", { s with net := ⟨e, true⟩ }) :: moves
  if s.busy then
    let n := if s.view.ended then s.issued.length else s.view.count
    let finishedStale := s.net.ended && !s.view.ended
    let t := { s with busy := false, published := s.issued.take n, finishedStale }
    moves := ("finish", t) :: moves
  else
    if s.net != s.view then moves := ("swap", { s with view := s.net }) :: moves
    let tip := s.issued.length
    let advance := tip < 3 && (s.view.ended || tip < s.view.count + p)
    let issued := (List.range (if advance then tip+1 else tip)).map s.view.frame
    if issued != s.issued then
      moves := ("issue", { s with issued, busy := true }) :: moves
  return moves

def gameSafe (p : Nat) (s t : Game) : Bool :=
  let old := s.published.length
  let retained := s.issued.length - p
  let oracle : Facts := ⟨t.finalEnd.getD t.net.count, true⟩
  let stable := t.published.take old == s.published && t.issued.take old == s.published
  let restored := t.issued.take retained == s.issued.take retained
  stable && restored && (!t.view.ended → t.issued.length ≤ t.view.count+p) &&
    (t.finalEnd.isNone || t.published == (List.range t.published.length).map oracle.frame) &&
    (s.sealedAt.isNone || s.net.count == t.net.count || s.finalEnd.any (t.net.count ≤ ·))

end Split

open Split

def checkProjections : IO Unit := do
  search "removal" ({} : Group) (groupMoves false) (fun s t => groupSafe s t && progress false t) [
    ("overlap", fun s => s.donor.cursor == 2 && s.d.c.cursor == 2 && s.linkB.isSome),
    ("partial donor lost", fun s => s.lostAfterFirstUpload && s.d.decision == some 2),
    ("lost before report", fun s => s.linkB.isNone && !s.donor.reported && s.d.decision == some 3),
    ("loss during download", fun s => s.lostDuringRepair && s.d.decision == some 3),
    ("overlapping stops", fun s => s.b.c.stopped && !s.d.c.reported && s.d.c.count > 0 && s.b.c.count == 2),
    ("second decided before first installed", fun s => s.b.decision.isSome && !s.d.c.installed),
    ("inverted ends", fun s => s.b.c.installed && s.b.c.count == 1 && s.d.c.count == 3),
    ("equal ends", fun s => s.b.c.installed && s.d.c.count == s.b.c.count)] true
  search "voluntary" voluntary (groupMoves false) (fun s t => groupSafe s t && progress false t) [
    ("both early", fun s => s.d.c.publications == [2] && !s.d.c.reported &&
      s.donor.publications == [2] && !s.donor.reported),
    ("await commit", fun s => s.d.c.count == 2 && s.d.c.publications.isEmpty && s.d.c.reported),
    ("lost after early", fun s => s.donor.publications == [2] && s.linkB.isNone && !s.donor.reported),
    ("both installed", fun s => s.linkB.isNone && s.d.c.installed && s.b.c.installed)] true
  search "blocked report" ({} : Group) (groupMoves true) groupSafe [
    ("FIFO deadlock", fun s => s.linkC.up == [(.d, .report, 0), (.b, .report, 0)] &&
      !progress true s && progress false s)] true
  -- Reopening a sealed route could replace a published removal with a press.
  let left : Game := { net := ⟨0, true⟩, view := ⟨0, true⟩, sealedAt := some 0,
                       finalEnd := some 0, issued := [.left], published := [.left] }
  let reopened := { left with net := ⟨1, true⟩, view := ⟨1, true⟩ }
  if gameSafe 1 left reopened then throw <| IO.userError "accepted late packet"
  IO.println "rejected late input after removal at zero"
  search "pair" ({} : Pair) (pairMoves false) (fun _ t => within t.a t.b && within t.b t.a) [
    ("tight", fun s => s.a.packets.length == s.b.received+2),
    ("stale ACK", fun s => s.a.ack < s.b.received && s.a.packets.length == s.a.ack+2)]
  search "discard held ACK" ({} : Pair) (pairMoves true)
    (fun _ t => t.a.packets.length ≤ t.b.received+2 && t.b.packets.length ≤ t.a.received+2)
    [("overflow", fun s => s.a.packets.length > s.a.ack+2)]
  for p in [0, 1, 8] do
    search s!"worker P={p}" ({} : Game) (gameMoves p) (gameSafe p) [
      ("busy at commit", fun s => s.busy && s.net.ended && !s.view.ended),
      ("repaired and advanced", fun s => s.sealedAt == some 0 && s.finalEnd == some 2 && s.published.length == 3),
      ("stale completion", fun s => s.finishedStale && !s.published.isEmpty)]
