import Std

/- One unordered pair of authenticated client IDs in a session. Their private
   numbers are allocated in authority order, before setup, including failed
   attempts. A connection is an application object; replacing it never permits
   a queued callback to address the replacement by ID alone. -/
namespace Lifetime

structure Link where
  left : Option Nat := none
  right : Option Nat := none
  next : Nat := 1
  round : Nat := 0

def Link.flip (s : Link) : Link := {s with left := s.right, right := s.left}

-- Keep every packet ever created, even if it was never flushed. Only the
-- maximum and (for tentative traffic) round are carried; x and y are ghosts.
structure Packet where
  x : Nat
  y : Nat
  round : Nat

def Packet.flip (p : Packet) : Packet := ⟨p.y,p.x,p.round⟩

def Packet.tag (p : Packet) := max p.x p.y

def At (s : Link) (p : Packet) := s.left = some p.x ∧ s.right = some p.y

def Below (s : Link) := ∀ i, s.left = some i ∨ s.right = some i → i < s.next

def Authentic (s : Link) (p : Packet) :=
  p.tag < s.next ∧ p.round ≤ s.round ∧
  (∀ i, s.left = some i → i = p.x ∨ p.tag < i) ∧
  (∀ i, s.right = some i → i = p.y ∨ p.tag < i)

def Safe (s : Link) (wire : List Packet) := Below s ∧ ∀ p ∈ wire, Authentic s p

-- A right-side change is a left-side change on the flipped pair. Rounds
-- increase even when a cut changes without changing either endpoint.
inductive Step : Link → List Packet → Link → List Packet → Prop where
  | allocate (s w) (vacant : s.left = none) :
      Step s w {s with left := some s.next, next := s.next + 1} w
  | retire (s w) : Step s w {s with left := none} w
  | elsewhere (s w) : Step s w {s with next := s.next + 1} w
  | rearm (s w) : Step s w {s with round := s.round + 1} w
  | emit (s w p) (openPair : At s p) (current : p.round = s.round) : Step s w s (p :: w)
  | reverse (s w) : Step s w s.flip (w.map Packet.flip)

theorem initial : Safe {} [] := by simp [Safe, Below]

theorem preserves {s t w v} (safe : Safe s w) (change : Step s w t v) : Safe t v := by
  obtain ⟨bound, packets⟩ := safe
  cases change with
  | allocate =>
    constructor
    · intro i h
      simp at h
      rcases h with h | h
      · simp; omega
      · have := bound i (.inr h); simp; omega
    · intro p hp
      obtain ⟨a,b,_,d⟩ := packets p hp
      exact ⟨Nat.lt_succ_of_lt a,b,fun i hi => .inr (by simp at hi; omega),d⟩
  | retire =>
    exact ⟨fun i hi => bound i (.inr (by simpa using hi)), fun p hp => by
      obtain ⟨a,b,_,d⟩ := packets p hp
      exact ⟨a,b,by simp,d⟩⟩
  | elsewhere =>
    exact ⟨fun i hi => Nat.lt_succ_of_lt (bound i hi), fun p hp => by
      obtain ⟨a,b⟩ := packets p hp
      exact ⟨Nat.lt_succ_of_lt a,b⟩⟩
  | rearm =>
    exact ⟨bound, fun p hp => by
      obtain ⟨a,b,c⟩ := packets p hp
      exact ⟨a,Nat.le_succ_of_le b,c⟩⟩
  | emit p live current =>
    refine ⟨bound, ?_⟩
    simp only [List.forall_mem_cons]
    have := bound _ (.inl live.1)
    have := bound _ (.inr live.2)
    refine ⟨⟨by unfold Packet.tag; omega, by omega, ?_, ?_⟩, packets⟩
    · intro i hi; exact .inl (Option.some.inj (hi.symm.trans live.1))
    · intro i hi; exact .inl (Option.some.inj (hi.symm.trans live.2))
  | reverse =>
    refine ⟨fun i hi => bound i hi.symm, ?_⟩
    simp only [List.forall_mem_map]
    intro p hp
    obtain ⟨a,b,c,d⟩ := packets p hp
    simpa only [Authentic, Packet.tag, Link.flip, Packet.flip, Nat.max_comm p.y p.x] using
      (show p.tag < s.next ∧ p.round ≤ s.round ∧ _ ∧ _ from ⟨a,b,d,c⟩)

-- The filter precedes all effects, including liveness, ACKs and held data.
-- The continuation can update arbitrary state. Stable traffic does not depend
-- on preparation rounds; old tentative traffic must match its exact cut.
def deliver {α : Type} (x y round : Nat) (tentative : Bool) (p : Packet)
    (before : α) (apply : α → α) : α :=
  if max x y == p.tag && (!tentative || round == p.round) then apply before else before

theorem isolation {α : Type} {s w p x y} (safe : Safe s w) (sent : p ∈ w)
    (left : s.left = some x) (right : s.right = some y) (tentative : Bool)
    (stale : x ≠ p.x ∨ y ≠ p.y ∨ (tentative = true ∧ s.round ≠ p.round))
    (before : α) (apply : α → α) :
    deliver x y s.round tentative p before apply = before ∧
    deliver y x s.round tentative p.flip before apply = before := by
  obtain ⟨_,_,a,b⟩ := safe.2 p sent
  have hx := a _ left
  have hy := b _ right
  simp only [deliver, Packet.flip, Packet.tag, Bool.and_eq_true, beq_iff_eq,
    Bool.or_eq_true, Bool.not_eq_true']
  unfold Packet.tag at hx hy
  cases tentative <;> constructor <;> split <;> first | rfl | simp_all <;> omega

theorem current {α : Type} (p : Packet) (tentative : Bool) (before : α) (apply : α → α) :
    deliver p.x p.y p.round tentative p before apply = apply before ∧
    deliver p.y p.x p.round tentative p.flip before apply = apply before := by
  simp [deliver, Packet.flip, Packet.tag]

-- The application selects the current authenticated connection. Deferred
-- protocol work (e.g. a report about B on the authority's continuing link)
-- must also name the correct stream. Neither comparison replaces the other.
def dispatch {α : Type} (connection stream source subject : Nat) (before : α) (apply : α → α) :=
  if connection == source && stream == subject then apply before else before

theorem staleWork {α : Type} {connection stream source subject : Nat}
    (different : connection ≠ source ∨ stream ≠ subject) (before : α) (apply : α → α) :
    dispatch connection stream source subject before apply = before := by
  unfold dispatch
  split <;> simp_all <;> omega

-- A real collision if an old route may open with a later allocation after
-- its replacement exists. Changing the tag comparison alone cannot help.
theorem overlapCollision :
    deliver 5 6 0 false ⟨4,6,0⟩ 0 Nat.succ = 1 ∧ deliver 6 5 0 false ⟨6,4,0⟩ 0 Nat.succ = 1 := by decide

#print axioms initial
#print axioms preserves
#print axioms isolation
#print axioms current
#print axioms staleWork
#print axioms overlapCollision
end Lifetime
