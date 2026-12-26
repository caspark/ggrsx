# What can a game safely confirm when a player leaves?

The model calls an input confirmed once it has been simulated with actual
inputs through that tick. The trace comparisons use no deliberate replay,
so this is also the prefix before `confirmed_until()`. With deliberate
replay, the game keeps the replay window even when all inputs are final.

A and B both see C leave. B received one more input from C than A did.
Can either game take back a shot it has already confirmed? Can the games
confirm different shots? This model answers **no** to the first question
and **yes** to the second. The difference matters when the game commits
an effect it cannot undo.

## Run the checks

Use stable Rust, `cargo-nextest` and Lean 4.35.0. If you use Elan, install
the version in `verification/lean-toolchain`. From the repository root, run:

```sh
bash verification/check.sh
```

The command checks the proofs, explores the finite model and compares the
results with real Rust sessions. It also checks that a false confirmation
fails for the expected reason. The model uses only Lean's standard library.
Ordinary `cargo nextest run` replays the disagreement without requiring Lean.

## What the proof covers

[Model.lean](Model.lean) describes one survivor's view. All real inputs are
button presses. The game predicts no press and can run one tick ahead.
The local input is always present. A frame records the other survivor's
button, C's button or absence, and whether C leaves at that tick.

Each input stream starts at zero and has no gaps in the inputs made available
to the game. A departure report gives the first tick without C. A survivor
keeps C's inputs only up to the earlier of that tick and its own first missing
input. If this would change an already confirmed tick, the session stops.

Lean checks three results for arbitrarily long lists of local actions:

- `View.preserves` shows that one step preserves the bounds in `View.Safe`
  and never reduces confirmation.
- `View.runSafe` establishes the bounds from the initial state.
  Confirmation cannot exceed known or issued inputs.
  At most one issued tick remains speculative, and C's cutoff cannot exceed
  the number of inputs received from C.
- `View.stableHistory` shows that a later step preserves the exact frame at
  every previously confirmed tick, including its membership change.

These are proofs about this button game in Lean. The local theorems do not
need the scheduler to exclude impossible actions. The search and Rust replay
below impose those restrictions. We check the axioms of the results against
Lean's standard `propext`, `Classical.choice` and `Quot.sound`.

## What the search covers

[Search.lean](Search.lean) explores two survivors with at most two issued
ticks each. C has already sent both inputs. The network can withhold them
independently. A and B must sample their own inputs before the other can
receive them. Either can disconnect C locally or receive the other's latest
departure report. A conflict ends the search on that path.

Each survivor can have one outstanding batch. A packet may arrive while
the worker runs. The game waits for the worker before advancing again.
The search requires a restore at the first changed or new input. The game
keeps the last completed snapshot and its predecessor, but can discard
snapshots before its last completed confirmation. The search keeps a separate
record of committed inputs and compares it with every later revision. It
checks the buttons and roster independently of the rule that constructs
them. If A and B accepted the same number of inputs from C, they must
agree on C's inputs and membership for every tick both have committed.

The search reaches 52,304 states and checks 282,712 transitions. Two additional
checks allow a third local sample, so a game can correct its final guess:

- For every state without a departure, Lean tries one schedule after delivery
  recovers. In each round both games finish outstanding work, receive all
  available inputs and ask for another tick if needed. Both must commit two
  real presses from each player within four rounds. This is a bounded check
  of one schedule, not a liveness proof or a time bound.
- After each transition, the search checks whether the survivor that just
  acted can correct tick 1. If the worker is idle and a button or membership
  changed, the next batch must restore snapshot 1 and apply that change.
  The search checks the batch but does not explore any further deliveries
  on that path. Rust replays all 22,248 such requests, for a total of
  304,960 comparisons.

## Reading a counterexample

Lowercase letters act on A and uppercase letters act on B:

| Action | Meaning |
| --- | --- |
| `a` | Ask for work, collecting a sample only if needed. |
| `f` | Finish the batch and commit its confirmed effects. |
| `p` | Deliver the other survivor's latest input packet. |
| `c` | Deliver C's next packet. |
| `d` | Disconnect C locally. |
| `r` | Deliver the other survivor's latest departure report. |

For example, `dafCPApafFR` breaks agreement:

1. `daf`: A disconnects C before receiving any input from C, then runs tick
   zero with a prediction for B. A cannot commit it yet.
2. `CPA`: B receives C's first press and A's input. B issues tick zero with C.
3. `pa`: A receives B's press and issues the correction without C.
4. `fF`: Both games finish. A commits C's removal and B commits C's press.
5. `R`: B receives A's report. B stops with `HistoryUnavailable(0)`.

The search also requires agreement in other schedules, including one where
both receive C's first press. It checks that the safety conditions reject
both an invented release and a missing departure.

## How the Rust comparison works

For each distinct Lean state, the search keeps one shortest path. It appends
each enabled action and writes the expected observations of both games.
[The Rust test](../tests/model.rs) starts fresh sessions for every resulting
path. It delivers real datagrams and compares the final observations. Each
nonempty prefix also has its own row. Two paths to the same Lean state may
have different hidden Rust state. Only one continues from that state.

The fields after the path describe A and B respectively. Within each field,
colons separate the sample count, known and confirmed boundaries, pending
restore tick, completed snapshot, departure notice, failure tick, issued
frames and committed frames. Each frame has three characters: the other
survivor's button, C's button and the removal flag. `-` means absent.

The comparison tests these observations, not every Rust execution. It assumes
honest senders, correct routing, identical initial state and deterministic
execution. It omits input delay, matching predictions, forced replay, clock
changes, checksums, standalone receipts, storage pressure, tick overflow and
arbitrary packet contents or order. An exhaustive search within these bounds
does not establish agreement for a larger system or prove the Rust code.
