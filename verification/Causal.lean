import Std

/- Tick counts are exclusive naturals. Model one live pair. x is X → D,
   y is D → X. Stream bases are logical lower bounds, never sent packets.
   Real records are immutable. A burst captures the reverse receipt at packing,
   not at delivery. Any packed and popped burst can be lost, delayed, reordered,
   duplicated or held until a predecessor arrives. -/
namespace Causal

structure Flow where
  base : Nat
  issued : Nat
  applied : Nat
  sent : Nat
  received : Nat
  ack : Nat

structure Packet where
  first : Nat
  stop : Nat
  receipt : Nat

structure Pair where
  x : Flow
  y : Flow
  pending : List Packet
  back : List Packet

def Pair.flip (s : Pair) : Pair := ⟨s.y, s.x, s.back, s.pending⟩

def Flow.valid (x y : Flow) (packets : List Packet) :=
  x.base ≤ x.ack ∧ x.ack ≤ x.received ∧ x.received ≤ x.sent ∧
  x.sent ≤ x.applied ∧ x.applied ≤ x.issued ∧
  x.issued ≤ y.received + 255 ∧ x.received ≤ y.ack + 255 ∧
  ∀ p ∈ packets, x.base ≤ p.first ∧ p.first < p.stop ∧ p.stop ≤ x.applied ∧
    y.base ≤ p.receipt ∧ p.receipt ≤ y.received ∧ p.stop ≤ p.receipt + 255

def Safe (s : Pair) := s.x.valid s.y s.pending ∧ s.y.valid s.x s.back

-- A prefix can be old. The worker never sees an input before validation.
-- When applying a burst, use its saved receipt before exposing the run.
inductive Step : Pair → Pair → Prop where
  | issue (s : Pair) (seen tip delay : Nat) (view : seen ≤ s.y.received)
      (spec : tip ≤ seen + 127) (cap : delay ≤ 127) (fresh : s.x.issued ≤ tip + delay) :
      Step s {s with x.issued := tip + delay + 1}
  | apply (s : Pair) (n : Nat) (more : s.x.applied ≤ n) (done : n ≤ s.x.issued) :
      Step s {s with x.applied := n}
  | pack (s : Pair) (l r : Nat) (lo : s.x.base ≤ l) (run : l < r) (hi : r ≤ s.x.applied) :
      Step s {s with pending := ⟨l,r,s.y.received⟩ :: s.pending}
  | pop (s : Pair) (p : Packet) (packed : p ∈ s.pending) (covered : p.first ≤ s.x.sent) :
      Step s {s with x.sent := max s.x.sent p.stop}
  | decode (s : Pair) (p : Packet) (packed : p ∈ s.pending) (out : p.stop ≤ s.x.sent)
      (gapless : p.first ≤ s.x.received) :
      Step s {s with x.received := max s.x.received p.stop, y.ack := max s.y.ack p.receipt}
  | ack (s : Pair) (n : Nat) (truth : n ≤ s.x.received) :
      Step s {s with x.ack := max s.x.ack n}

-- c is AFTER direct overlap or a mutually established history origin. f is
-- D's first nonimplicit tick. D has not produced any real input at this cut.
-- Old in-flight X packets carry no D receipt (interpreted as the origin).
def initial (h c r sent applied issued f : Nat) (old : List Packet) : Pair :=
  ⟨⟨h,issued,applied,sent,r,c⟩, ⟨f,f,f,f,f,f⟩, old, []⟩

theorem start (h c r sent applied issued f t T k : Nat) (old : List Packet)
    (cuts : h ≤ c ∧ c ≤ r ∧ r ≤ sent ∧ sent ≤ applied ∧ applied ≤ issued)
    (budget : T + k ≤ c + 255) (eligible : t ≤ T) (origin : f = t + k)
    (before : issued ≤ t + 255 ∨ issued ≤ f + 255)
    (packets : ∀ p ∈ old, h ≤ p.first ∧ p.first < p.stop ∧ p.stop ≤ applied ∧ p.receipt = f) :
    Safe (initial h c r sent applied issued f old) := by
  simp [Safe, initial, Flow.valid]
  refine ⟨⟨by omega, by omega, by omega, by omega, by omega, by omega, by omega, ?_⟩, by omega⟩
  intro p hp
  have := packets p hp
  exact ⟨by omega, by omega, by omega, by omega, by omega, by omega⟩

theorem flip {s : Pair} (ok : Safe s) : Safe s.flip := ⟨ok.2, ok.1⟩

theorem preserves {s t : Pair} (ok : Safe s) (step : Step s t) : Safe t := by
  obtain ⟨⟨a,b,c,d,e,g,h,forward⟩,⟨i,j,k,l,m,n,o,backward⟩⟩ := ok
  cases step with
  | issue | ack =>
    simp only [Safe, Flow.valid]
    exact ⟨⟨by omega, by omega, by omega, by omega, by omega, by omega, by omega, forward⟩,
      ⟨by omega, by omega, by omega, by omega, by omega, by omega, by omega, backward⟩⟩
  | apply =>
    refine ⟨⟨a,b,c,?_,?_,g,h,?_⟩, ?_⟩
    · simp; omega
    · simp; omega
    · intro p hp; have := forward p hp; simp; omega
    · exact ⟨i,j,k,l,m,n,o,backward⟩
  | pack =>
    refine ⟨⟨a,b,c,d,e,g,h,?_⟩, ⟨i,j,k,l,m,n,o,backward⟩⟩
    simp only [List.forall_mem_cons]
    exact ⟨by omega, forward⟩
  | pop p hp _ =>
    have := forward p hp
    exact ⟨⟨a,b,by simp; omega,by simp; omega,e,g,h,forward⟩, ⟨i,j,k,l,m,n,o,backward⟩⟩
  | decode p hp _ _ =>
    have := forward p hp
    simp only [Safe, Flow.valid]
    refine ⟨⟨a, by omega, by omega,d,e,g,by omega,forward⟩,
      ⟨by omega, by omega,k,l,m,by omega,o,?_⟩⟩
    intro q hq; have := backward q hq; omega

-- A donor is any machine that accepted only records that X had released
-- before X ceased depending on this recipient. No pair budget with the donor.
theorem coverage {s : Pair} (ok : Safe s) (donor : Nat) (released : donor ≤ s.x.applied) :
    s.x.issued ≤ s.x.ack + 510 ∧ donor ≤ s.x.received + 510 ∧
    s.x.received ≤ s.y.applied + 255 ∧
    (∀ p ∈ s.pending, p.receipt ≤ s.y.sent ∧ p.stop ≤ s.y.applied + 255 ∧
      p.stop ≤ s.x.received + 510) := by
  obtain ⟨⟨_,_,_,_,_,_,_,fwd⟩,⟨_,_,_,_,_,_,_,_⟩⟩ := ok
  refine ⟨by omega, by omega, by omega, ?_⟩
  intro p hp; have := fwd p hp; omega

-- If C loses its authority link, an uninformed C cannot obtain more authority
-- inputs beyond the last released cut. If there is a marker and C consumed it,
-- C must instead have used D while both were still recovery participants.
theorem unresolved (seen tip delay T k c : Nat) (unmarked : seen ≤ T)
    (spec : tip ≤ seen + 127) (cap : delay ≤ 127) (ready : T + k ≤ c + 255) :
    tip + delay + 1 ≤ c + 510 := by omega

-- Marker at the front of an already prepared fill can be consumed before
-- its end is compared to the deadline. The skew is evaluated at the slot.
theorem fill (t T k c size : Nat) (eligible : t ≤ T) (budget : T + k ≤ c + 255)
    (run : 1 ≤ size ∧ size ≤ 128) : t + size ≤ c + 510 ∧ t + k ≤ c + 255 := by omega

-- Delayed control and no retries need not deliver the marker alone. Accept
-- a whole honest burst bounded by the remote's dependence on this stream.
theorem bootstrap (c t k end_ : Nat) (fresh : t + k ≤ c + 255)
    (live : end_ ≤ t + k + 255) : end_ ≤ c + 510 := by omega

-- E follows D. D may still have no actual transmissions. A later marker
-- and smaller lead may put E's origin BEFORE D's. Check both directions.
theorem emptyPair (td te kd ke : Nat) (later : td < te) (lead : kd ≤ 255)
    (other : te + ke ≤ td + kd + 255) :
    max (td + kd) (te + ke) ≤ min (td + kd) (te + ke) + 255 := by omega

-- At Stop(C) survivor D has retained only direct records since H and
-- at most the latest 510. The host's initial h comes from the same stream
-- that supplied D's archive. Downloads use A's independent donor suffix.
theorem repair (H h r e slow : Nat) (archive : H ≤ h) (upload : r ≤ h + 510)
    (total : e ≤ slow + 510) :
    (∀ i, h ≤ i → i < r → max H (r - 510) ≤ i) ∧
    (∀ i, slow ≤ i → i < e → e - 510 ≤ i) := by
  constructor <;> intro i _ _ <;> omega

-- W is the first tick not yet freed by completed replay, not the moving
-- receive cursor. B is a count budget; bytes require an independent check.
theorem renew (W W' B old new_ : Nat) (progress : W ≤ W') (more : old ≤ new_)
    (room : new_ + 510 ≤ W + B) :
    old + 510 ≤ W' + B ∧ new_ + 510 ≤ W' + B := by omega

-- Both directions can make progress independently. The packet history is
-- ghost state, not an implementation queue.
inductive Run : Pair → Pair → Prop where
  | start (s) : Run s s
  | forward {s t u} : Run s t → Step t u → Run s u
  | backward {s t u} : Run s t → Step t.flip u → Run s u.flip

theorem live {s t} (ok : Safe s) (run : Run s t) : Safe t := by
  induction run with
  | start => exact ok
  | forward _ step ih => exact preserves ih step
  | backward _ step ih => exact flip (preserves (flip ih) step)

-- Project the same source at two recipients: A at seal and a slow survivor.
-- All donated records were released while the source still depended on each
-- remaining endpoint. Compare the final end directly with the slow survivor;
-- separate distances to A could otherwise add up to 1020.
theorem donation {a slow : Pair} (host : Safe a) (survivor : Safe slow)
    (H donor final : Nat) (covered : H ≤ a.x.received)
    (released : donor ≤ a.x.applied ∧ final ≤ slow.x.applied) :
    (∀ i, a.x.received ≤ i → i < donor → max H (donor - 510) ≤ i) ∧
    (∀ i, slow.x.received ≤ i → i < final → final - 510 ≤ i) :=
  repair H _ _ _ _ covered (coverage host _ released.1).2.1 (coverage survivor _ released.2).2.1

#print axioms live
#print axioms donation
#print axioms repair
#print axioms renew
#print axioms start
#print axioms flip
#print axioms preserves
#print axioms coverage
#print axioms unresolved
#print axioms fill
#print axioms bootstrap
#print axioms emptyPair
end Causal
