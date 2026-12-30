import Explore
open Admission (Steps explore)

namespace Handover

-- X's byte stream. Two encodings 99 and 1 denote the same game value.
def raw (t : Nat) := if t == 1 || t == 3 then 99 else 10 + t

def delta (t : Nat) := raw (t-1) ^^^ raw t

def seam (revision : Nat) := 4 + revision

inductive Fault where
  | clean | canonical | earlyAck | arrival | probeOnly | staleVote | staleAck
  | leak | duplicate | skip | credit | oldData | expired | noReceipt | lostReplay | hole
  deriving BEq, Repr

inductive Action where
  | restore | write | read | issue | complete | send | first | second | ready | ack
  | offer | commit | publish | revise | reset | oldAck | oldPacket | oldVote | evict | cancel | age
  deriving BEq, Repr

structure State where
  restored : Bool := false
  written : Nat := 2
  received : Nat := 2
  issued : Bool := false
  done : Nat := 2
  archiveBase : Nat := 99
  oldest : Nat := 2
  replay : List Nat := []
  rev : Nat := 0
  localRev : Nat := 0
  sent : Bool := false
  first : Bool := false
  second : Bool := false
  ready : Bool := false
  direct : List Nat := []
  ack : Nat := 0
  vote : Option Nat := none
  winner : Bool := false
  published : List Nat := []
  retiredAck : Nat := 0
  retiredData : Bool := false
  retiredVote : Bool := false
  cancelled : Bool := false
  aged : Bool := false
  deriving BEq, Hashable, Repr, Inhabited

-- Retain both bases during overlap. A held second packet has no effect on ACK.
def decode (s : State) : State := Id.run do
  let h := seam s.localRev
  if s.received != h || !s.first then return s
  let x := s.archiveBase ^^^ delta h
  return {s with direct := if s.second then [x, x ^^^ delta (h+1)] else [x]}

def step (f : Fault) (s : State) (a : Action) : State := Id.run do
  if s.cancelled || !s.published.isEmpty then return s
  let h := seam s.localRev
  if s.winner then
    if a != .publish then return s
    let run := if f == .duplicate then s.direct ++ s.direct else if f == .skip then s.direct.drop 1 else s.direct
    return {s with published := run}
  match a with
  | .restore => return {s with restored := true}
  | .write =>
    let creditBase := if f == .credit then s.received else s.done
    if s.written < h && s.written < creditBase + 1 then return {s with written := s.written + 1}
  | .read =>
    if s.received < s.written then
      let b := s.archiveBase ^^^ delta s.received
      return decode {s with received := s.received+1, archiveBase := if f == .canonical && b == 99 then 1 else b}
  | .issue => if s.restored && s.done < s.received then return {s with issued := true}
  | .complete =>
    if s.issued then return {s with done := s.done + 1, issued := false, replay := s.replay ++ [s.archiveBase]}
  | .send => return {s with sent := true}
  | .first | .oldPacket =>
    let stamp := if a == .oldPacket then 0 else s.localRev
    let emitted := if a == .oldPacket then s.retiredData else s.sent
    if emitted && (stamp == s.localRev || f == .oldData) then return decode {s with first := true}
  | .second => if s.sent then return decode {s with second := true}
  | .ready =>
    let work := if f == .arrival then s.received else s.done
    if work == h && (!s.direct.isEmpty || f == .probeOnly) then return {s with ready := true}
  | .ack | .oldAck =>
    let stamp := if a == .oldAck then 0 else s.localRev
    let receipt := if a == .oldAck then s.retiredAck else
      if f == .earlyAck && s.second then h+2 else if s.direct.isEmpty then 0 else h+s.direct.length
    if s.sent && receipt ≤ h+2 && (stamp == s.localRev || f == .staleAck) then
      return {s with ack := max s.ack receipt}
  | .offer =>
    -- The learner can send Ready before X has received its direct ACK.
    -- This offer combines the two independently arriving observations.
    if s.ready &&
        (s.ack > h || f == .noReceipt || f == .probeOnly) then return {s with vote := some s.localRev}
  | .commit | .oldVote =>
    let vote := if a == .oldVote then (if s.retiredVote then some 0 else none) else s.vote
    if vote.isSome && (vote == some s.rev || f == .staleVote) && (!s.aged || f == .expired) then
      return {s with winner := true}
  | .publish => if f == .leak then return {s with published := s.direct}
  | .revise =>
    -- Replace the cut on age alone or on admitting E (known future origin).
    -- rev is the round, so it changes even if the roster stays the same.
    if s.rev == 0 then return {s with rev := 1}
  | .reset =>
    -- Ordered disposition to D; keep archive/worker progress, forget old vote.
    if s.rev != s.localRev then
      return {s with
        localRev := 1, retiredAck := if s.direct.length == 2 then 6 else 0,
        retiredData := s.sent, retiredVote := s.vote.isSome
        first := false, second := false, sent := false, direct := []
        replay := if f == .lostReplay then [] else s.replay
        cancelled := s.oldest > s.written && f != .hole
        ack := 0, vote := none, ready := false, aged := false}
  | .evict =>
    -- Bytes accepted by the writer survive eviction. Remember a hole beyond
    -- the current H, in case the next round needs it.
    if s.oldest < 5 then
      return {s with oldest := s.oldest+1, cancelled := s.oldest ≥ s.written && s.written < h}
  | .cancel => return {s with cancelled := true}
  | .age => if s.rev == 0 then return {s with aged := true}
  return s

def actions : List Action := [.restore,.write,.read,.issue,.complete,.send,.first,.second,.ready,.ack,
  .offer,.commit,.publish,.revise,.reset,.oldAck,.oldPacket,.oldVote,.evict,.cancel,.age]

def error (s : State) : Option String := Id.run do
  let h := seam s.localRev
  if s.written > s.done + 1 then return some "credit"
  if s.done > s.received || s.received > s.written || s.written > h then return some "history order"
  if !s.cancelled && s.written < h && s.oldest > s.written then return some "missing history"
  if s.replay != (List.range' 2 (s.done-2)).map raw then return some "bad replay"
  if s.archiveBase != raw (s.received-1) then return some "basis"
  if s.direct != ((List.range s.direct.length).map fun i => raw (h+i)) then return some "wrong XOR"
  if !s.sent && (s.first || s.second) then return some "wrong packet"
  if s.ack > h + s.direct.length then return some "unearned ACK"
  if s.ready && s.done != h then return some "unfinished replay"
  if s.ready && s.direct.isEmpty then return some "no direct evidence"
  if s.vote.isSome && s.ack ≤ h then return some "no direct ACK"
  if s.winner && (s.localRev != s.rev || s.vote != some s.rev) then return some "wrong roster"
  if s.winner && s.aged then return some "expired vote"
  if !s.published.isEmpty then
    if !s.winner then return some "leak"
    if s.done != h || s.received != h then return some "history seam"
    if s.replay ++ s.published != (List.range' 2 (h+s.direct.length-2)).map raw then return some "coverage"
  return none

def rank (s : State) := s.oldest + 100*s.rev + 30*s.localRev + s.written + s.received + 2*s.done +
  s.issued.toNat + s.restored.toNat + s.sent.toNat + s.first.toNat + s.second.toNat +
  s.ready.toNat + s.ack + s.vote.isSome.toNat + s.winner.toNat + s.published.length +
  s.cancelled.toNat + s.aged.toNat

def moves (f : Fault) (s : State) : Steps State := actions.filterMap fun a =>
  let t := step f s a
  if s == t then none else some (reprStr a, t)

def problem (s t : State) : Option String := Id.run do
  if let some msg := error t then return some msg
  if s.localRev != t.localRev && (s.done != t.done || s.received != t.received || !t.direct.isEmpty) then
    return some "reset"
  if s.done != t.done && (!s.restored || !s.issued || s.done ≥ s.received) then return some "bad completion"
  if !t.cancelled && t.published.isEmpty then
    -- An aged round may need replacement. Neither a fresh fault nor voluntary
    -- cancellation counts as service; an uncovered reset must decline.
    let service := actions.filter fun a => ![Action.cancel,.age,.evict].contains a && (a != .revise || t.aged)
    if !service.any (fun a => step .clean t a != t) then return some "blocked handover"
  return none

-- Deliberately reuse the same endpoints. The old receipt even fits the new
-- sent range. Test all three stale deliveries at every reachable replacement,
-- including when current traffic has already certified the new vote.
def unchanged (s : State) := [Action.oldAck,.oldPacket,.oldVote].all fun a => step .clean s a == s

def run : IO Unit := do
  let check := fun s t => if unchanged t then problem s t else some "stale cut traffic"
  explore "handover" ({} : State) (moves .clean) rank check [
    ("before restore",fun s => !s.restored && s.received > 2),
    ("held before basis",fun s => s.first && s.second && s.direct.isEmpty),
    ("evicted on rearm",fun s => s.cancelled && s.done == 4 && s.oldest == 5 && s.localRev == 1),
    ("late ACK fits but is stale",fun s => s.retiredAck == 6 && s.sent && s.ack == 0),
    ("rearmed and published",fun s => s.retiredVote && s.published == [15]),
    ("Ready before ACK",fun s => s.ready && s.ack == 0),
    ("aged after offer",fun s => s.aged && s.vote.isSome),
    ("two direct records",fun s => s.published == [14,15])]
  for (f,msg) in [(Fault.credit,"credit"),(.canonical,"basis"),(.earlyAck,"unearned ACK"),
      (.arrival,"unfinished replay"),(.probeOnly,"no direct evidence"),(.noReceipt,"no direct ACK"),
      (.staleVote,"wrong roster"),(.staleAck,"unearned ACK"),(.oldData,"wrong packet"),
      (.expired,"expired vote"),(.leak,"leak"),(.duplicate,"coverage"),(.skip,"coverage"),
      (.lostReplay,"bad replay"),(.hole,"missing history")] do
    explore (reprStr f) ({} : State) (moves f) rank problem [] (some msg)

end Handover
