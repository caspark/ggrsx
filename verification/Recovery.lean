import Std

namespace Recovery

/- One stopped source. All input counts are exclusive. Each guest reports its
   consecutive prefix, uploading [host's initial count, its own count) first.
   Delivery is FIFO on each reliable guest-to-host link. Only the host may
   extend its prefix before the decision. No contradictory input values. -/
structure Guest where
  count : Nat
  cursor : Nat
  done : Bool

def Guest.cost (g : Guest) := if g.done then 1 else 2 + (g.count - g.cursor)

def Guest.covered (n : Nat) (g : Guest) :=
  if g.done then g.count ≤ n else g.cursor ≤ n

def covered (n : Nat) (gs : List Guest) := ∀ g ∈ gs, g.covered n

def cost (gs : List Guest) := (gs.map Guest.cost).sum

theorem initial (n : Nat) (rs : List Nat) :
    covered n (rs.map (fun r => ⟨r, n, false⟩)) := by
  intro g h
  obtain ⟨r, _, rfl⟩ := List.mem_map.mp h
  simp [Guest.covered]

inductive Step : Nat → List Guest → Nat → List Guest → Prop where
  | data (n : Nat) (x y : List Guest) (r c : Nat) (more : c < r) :
      Step n (x ++ ⟨r,c,false⟩ :: y) (max n (c+1)) (x ++ ⟨r,c+1,false⟩ :: y)
  | report (n : Nat) (x y : List Guest) (r c : Nat) (atEnd : r ≤ c) :
      Step n (x ++ ⟨r,c,false⟩ :: y) n (x ++ ⟨r,c,true⟩ :: y)
  | lose (n : Nat) (x y : List Guest) (g : Guest) :
      Step n (x ++ g :: y) n (x ++ y)

theorem preserves {n n' : Nat} {gs gs' : List Guest}
    (s : Step n gs n' gs') (h : covered n gs) :
    covered n' gs' ∧ n ≤ n' ∧ n' ≤ n+1 ∧ cost gs' < cost gs := by
  cases s with
  | data x y r c more =>
    have hc : c ≤ n := h ⟨r,c,false⟩ (by simp)
    refine ⟨?_, by omega, by omega, ?_⟩
    · intro g hg
      simp at hg
      rcases hg with hx | rfl | hy
      · have h0 := h g (by simp [hx])
        cases hg : g.done <;> simp [Guest.covered, hg] at h0 ⊢ <;> omega
      · exact Nat.le_max_right _ _
      · have h0 := h g (by simp [hy])
        cases hg : g.done <;> simp [Guest.covered, hg] at h0 ⊢ <;> omega
    · simp [cost, Guest.cost, List.sum_append]; omega
  | report x y r c atEnd =>
    have hc : c ≤ n := h ⟨r,c,false⟩ (by simp)
    refine ⟨?_, by omega, by omega, ?_⟩
    · intro g hg
      simp at hg
      rcases hg with hx | rfl | hy
      · exact h g (by simp [hx])
      · simpa [Guest.covered] using Nat.le_trans atEnd hc
      · exact h g (by simp [hy])
    · simp [cost, Guest.cost, List.sum_append]; omega
  | lose x y g =>
    refine ⟨?_, by omega, by omega, ?_⟩
    · intro g' hg'
      exact h g' (by simp at *; grind)
    · simp [cost, Guest.cost, List.sum_append]; split <;> omega

/-- Once every remaining guest reported, the host can supply every suffix.
    This is the maximum including any partial upload retained by the host. -/
theorem complete {n : Nat} {gs : List Guest} (h : covered n gs)
    (done : ∀ g ∈ gs, g.done = true) : ∀ g ∈ gs, g.count ≤ n := by
  intro g hg
  simpa [Guest.covered, done g hg] using h g hg

/-- Only a voluntary request carries a declaration. A mismatch changes
    neither the host's sealed count nor the ordinary upload protocol. -/
def finalAt (h : Nat) (claim : Option Nat) := claim == some h

/-- For a cooperating sender every accepted prefix came from assignments
    already applied at departure, including packets delivered before Stop.
    The queued assignments need not have reached the network worker. -/
def fixed (h n : Nat) (gs : List Guest) := n = h ∧ ∀ g ∈ gs, g.count ≤ h

theorem voluntary (h applied : Nat) (rs : List Nat)
    (sent : ∀ r ∈ rs, r ≤ applied) (early : finalAt h (some applied)) :
    fixed h h (rs.map (fun r => ⟨r, h, false⟩)) := by
  simp [finalAt] at early
  refine ⟨rfl, ?_⟩
  intro g hg
  obtain ⟨r, hr, rfl⟩ := List.mem_map.mp hg
  exact early ▸ sent r hr

/-- The ordinary protocol, including any number of losses, cannot move
    a published end. Even a duplicate upload cannot extend it. -/
theorem irrevocable {h n n' : Nat} {gs gs' : List Guest}
    (s : Step n gs n' gs') (before : fixed h n gs) : fixed h n' gs' := by
  cases s <;> simp [fixed, or_imp, forall_and] at * <;> grind

/-- At commitment the reported count bounds confirmed history, even if the
    game consumed a stale view. Predicting the client past removal cannot
    require an earlier restore than the retained prediction window. -/
theorem outstanding (r e known settled tip p : Nat) (report : r ≤ e)
    (stale : known ≤ r) (actual : settled ≤ known) (spec : tip ≤ known+p) :
    settled ≤ e ∧ tip-p ≤ e := by omega

#print axioms initial
#print axioms preserves
#print axioms complete
#print axioms voluntary
#print axioms irrevocable
#print axioms outstanding

end Recovery
