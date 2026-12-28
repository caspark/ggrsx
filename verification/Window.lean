import Std

namespace Window

/-- The recipient already has the decoding basis at the start of its gap.
    Given intact records for the gap, sequential decoding therefore recovers
    each actual value, without asking the game for an older world snapshot. -/
theorem decodeSuffix {Value Record : Type} (actual : Nat → Value)
    (record : Nat → Record) (decode : Value → Record → Value)
    (start stop : Nat) (basis : Value) (hb : basis = actual start)
    (intact : ∀ i, start ≤ i → i < stop → decode (actual i) (record i) = actual (i + 1))
    (bound : start ≤ stop) :
    (List.range' start (stop - start)).foldl (fun x i => decode x (record i)) basis = actual stop := by
  suffices ∀ k, start + k ≤ stop →
      (List.range' start k).foldl (fun x i => decode x (record i)) basis = actual (start + k) by
    simpa [Nat.add_sub_of_le bound] using this (stop - start) (by omega)
  intro k
  induction k with
  | zero => intro _; simpa using hb
  | succ k ih =>
    intro h
    rw [List.range'_concat, List.foldl_append, ih (by omega)]
    simpa [Nat.add_assoc] using intact (start + k) (by omega) (by omega)

#print axioms decodeSuffix

/-- The sender can sample once on its first stall. A delayed view of the
    other stream can tighten this bound, never loosen it. -/
structure Sender where
  prediction : Nat
  delay : Nat
  deriving Inhabited

def Sender.lead (s : Sender) := s.prediction + s.delay + 1

structure Link where
  assigned : Nat := 0
  accepted : Nat := 0
  ack : Nat := 0
  peer : Nat := 0
  donor : Nat := 0

/-- Peer data may be buffered. Use the production bounds at the creation
    of the final newly decoded input and its own piggyback receipt. -/
inductive Step (a b : Sender) : Link → Link → Prop where
  | assign (s : Link) (tip seen count : Nat) (view : seen ≤ s.peer)
      (spec : tip ≤ seen + a.prediction) (sample : count ≤ tip + a.delay + 1)
      (more : s.assigned ≤ count) : Step a b s { s with assigned := count }
  | accept (s : Link) (count : Nat) (sent : count ≤ s.assigned) :
      Step a b s { s with accepted := max count s.accepted }
  | donate (s : Link) (count : Nat) (sent : count ≤ s.assigned) :
      Step a b s { s with donor := max count s.donor }
  | receipt (s : Link) (ack : Nat) (truth : ack ≤ s.accepted) :
      Step a b s { s with ack := max s.ack ack }
  | decode (s : Link) (tip seen count ack : Nat) (truth : ack ≤ s.accepted)
      (spec : tip ≤ seen + b.prediction) (sample : count ≤ tip + b.delay + 1)
      (carried : seen ≤ ack) :
      Step a b s { s with peer := max s.peer count, ack := max s.ack ack }

def Valid (a b : Sender) (s : Link) :=
  s.ack ≤ s.accepted ∧ s.accepted ≤ s.assigned ∧ s.donor ≤ s.assigned ∧
  s.peer ≤ s.ack + b.lead ∧ s.assigned ≤ s.peer + a.lead

theorem initial (a b : Sender) : Valid a b {} := by simp [Valid]

theorem preserves {a b : Sender} {s t : Link} (h : Valid a b s) (step : Step a b s t) :
    Valid a b t := by
  cases step <;> simp [Valid, Sender.lead] at * <;> omega

theorem retained {a b : Sender} {s : Link} (h : Valid a b s) (i : Nat)
    (missing : s.accepted ≤ i) (available : i < s.donor) :
    s.assigned - s.ack ≤ a.lead + b.lead ∧ s.donor - (a.lead + b.lead) ≤ i ∧ i < s.donor := by
  unfold Valid at h
  omega

#print axioms initial
#print axioms preserves
#print axioms retained

/-- There is no requirement here that a donor exists or that any record
    is missing. A sender can retire records using its actual ACK cursor. -/
theorem unacked {a b : Sender} {s : Link} (h : Valid a b s) :
    s.assigned - s.ack ≤ a.lead + b.lead ∧ s.assigned - s.accepted ≤ a.lead + b.lead := by
  unfold Valid at h
  omega

#print axioms unacked

end Window
