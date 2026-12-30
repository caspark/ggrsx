import Std

namespace Admission

abbrev Steps (α : Type) := List (String × α)

-- All searches use bounded, strictly increasing ranks. Stuttering (no
-- service, duplicates, retries) is erased, not counted as progress.
def explore {α : Type} [BEq α] [Hashable α] [Inhabited α] [Repr α]
    (label : String) (start : α) (next : α → Steps α) (rank : α → Nat)
    (problem : α → α → Option String) (goals : List (String × (α → Bool)))
    (negative : Option String := none) : IO Unit := do
  let mut todo := #[(start, "")]
  let mut seen := ({} : Std.HashSet α).insert start
  let mut i := 0
  let mut edges := 0
  let mut terminals := 0
  let mut unmet := goals
  if let some err := problem start start then throw <| IO.userError err
  while i < todo.size do
    -- A runaway model is a failed check, never a depth-limited pass.
    if todo.size > 100000 then throw <| IO.userError s!"{label}: incomplete search"
    let (s,path) := todo[i]!
    i := i+1
    for (name, test) in unmet do
      if test s then IO.println s!"{label}: {name}:{path}"
    unmet := unmet.filter fun g => !g.2 s
    let moves := next s
    if moves.isEmpty then terminals := terminals+1
    for (a,t) in moves do
      edges := edges+1
      if rank t ≤ rank s then throw <| IO.userError s!"rank {path} {a}"
      if let some err := problem s t then
        if negative == some err then
          IO.println s!"{label}: caught {err}:{path} {a}"
          return
        throw <| IO.userError s!"{label}: {err}:{path} {a} {repr t}"
      if !seen.contains t then
        seen := seen.insert t
        todo := todo.push (t,path ++ " " ++ a)
  if negative.isSome || !unmet.isEmpty || edges == 0 || terminals == 0 then
    throw <| IO.userError s!"{label}: missed {negative} {unmet.map Prod.fst}"
  IO.println s!"{label}: {seen.size} states, {edges} edges, {terminals} terminal"

end Admission
