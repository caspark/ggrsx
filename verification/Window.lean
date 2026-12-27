import Trace

/- Follow one sender and two of its recipients. Both recipients remain in
   the session through recovery. The sender may have many more recipients;
   dropping one of those removes a constraint, not either of these two. -/
namespace Window

structure Link where
  /-- End of the consecutive prefix seen by the recipient needing help. -/
  received : Nat := 0
  /-- The sender's latest cumulative receipt from that recipient. -/
  ack : Nat := 0
  /-- End of the prefix sent to any recipient, including delayed inputs. -/
  sent : Nat := 0
  /-- End of the prefix available at the donor. -/
  donor : Nat := 0

inductive Action where
  | send (count : Nat)
  | deliver (untilTick : Nat)
  | deliverToDonor (untilTick : Nat)
  | acknowledge (untilTick : Nat)

def step (w : Nat) (s : Link) : Action → Link
  | .send count =>
    if s.sent + count ≤ s.ack + w then { s with sent := s.sent + count } else s
  | .deliver n => { s with received := max s.received (min n s.sent) }
  | .deliverToDonor n => { s with donor := max s.donor (min n s.sent) }
  | .acknowledge n => { s with ack := max s.ack (min n s.received) }

def Valid (w : Nat) (s : Link) :=
  s.ack ≤ s.received ∧ s.received ≤ s.sent ∧ s.donor ≤ s.sent ∧ s.sent ≤ s.ack + w

theorem valid (w : Nat) (events : List Action) : Valid w (events.foldl (step w) {}) := by
  suffices ∀ s, Valid w s → Valid w (events.foldl (step w) s) from
    this {} (by simp [Valid])
  induction events with
  | nil => exact fun _ h => h
  | cons a _ ih =>
    intro s h
    apply ih
    cases a <;> simp [Valid, step] at * <;> first | omega | split <;> simp_all <;> omega

/-- Every missing record is within the donor's last W. The predecessor
    of the first record may be *outside* those W, so we need its basis too. -/
theorem retained (w : Nat) (events : List Action) :
    let s := events.foldl (step w) ({} : Link)
    ∀ stop n : Nat, stop ≤ s.donor → s.received ≤ n → n < stop →
      s.donor - w ≤ n ∧ n < s.donor ∧ (n = 0 ∨ s.donor - (w + 1) ≤ n - 1) := by
  have h := valid w events
  intro s stop n high low missing
  change Valid w s at h
  unfold Valid at h
  omega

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

#print axioms valid
#print axioms retained
#print axioms decodeSuffix

end Window

open Trace

/-- One recipient acknowledges the first press immediately. The other
    delays its receipt. Only then can the sender fill the whole window. -/
def windowTrace (authorityBehind : Bool) : Run Unit := do
  let (behind, donor) := if authorityBehind then (0, 1) else (1, 0)
  let c := 2
  let start := [Window.Action.send 1, .deliver 1, .deliverToDonor 1].foldl (Window.step 128) {}
  let slow := Window.step 128 start (.send 128)
  let fast := Window.step 128 start (.acknowledge 1)
  unless slow.sent == start.sent do throw (IO.userError "sent before the slow receipt")

  advance c 1
  broadcast c
  -- These replies carry receipts, not new inputs.
  act s!"send:{donor}:!{c} delay:{c}:127"
  update c fun g => { g with delay := 127 }
  advance c 9 (some slow.sent)
  act s!"quiet:{c}"
  for i in [0, 1] do
    let link := if i == behind then slow else fast
    observe s!"unacked:{c}:{i}" (toString (link.sent - link.ack))
  act s!"send:{behind}:!{c}"

  let actions : List Window.Action := [.acknowledge 1, .send 128, .deliverToDonor 129, .send 1]
  let s := actions.foldl (Window.step 128) slow
  unless s.received == 1 && s.donor == 129 && s.sent == 129 do
    throw (IO.userError "the sender did not stop at the window boundary")
  for tick in [:129] do
    if tick == 1 then
      advance c 9 (some s.sent)
      send c [donor] [] (if authorityBehind then [behind] else [])
    for i in [behind, donor] do
      advance i 1
      broadcast i
    if tick == 0 then act s!"send:{c}:!{behind}:!{donor}"
  advance c 9 (some s.sent)
  observe s!"unacked:{c}:{behind}" (toString (s.sent - s.ack))
  inspect behind
  inspect donor
  unless (← game behind).count c == s.received && (← game donor).confirmed == s.donor do
    throw (IO.userError "the two recipients must differ by a full window")

  lose c
  prepare 1 c
  freeze [0, 1]
  report 1 [c]
  if authorityBehind then fetch 1 c s.donor else install 0 [(c, s.donor)]
  for _ in [s.received:s.donor] do
    repair donor behind c
    if authorityBehind && (← game behind).count c == s.donor then install 0 [(c, s.donor)]
    inspect behind
  commitMessage 1 s.donor
  install 1 [(c, s.donor)]
  for i in [0, 1] do events i
  advance behind 1
