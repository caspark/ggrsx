# Recovering inputs when a client leaves

The model calls an input confirmed once it has been simulated with actual
inputs through that tick. The trace comparisons use no deliberate replay,
so this is also the prefix before `confirmed_until()`. With deliberate
replay, the game keeps the replay window even when all inputs are final.

A and B are playing with C. Only B saw C fire a shot. Can A remove C
before the shot? If B already confirmed it, no. A has to recover the input
and simulate the shot. If neither game confirmed it, the shot can still
be undone. The authority chooses the **largest confirmation boundary**
reported by the survivors, not the largest number of packets received.

## Run the checks

Use stable Rust, `cargo-nextest` and Lean 4.35.0. With Elan, install the
version in `verification/lean-toolchain`. From the repository root run:

```sh
bash verification/check.sh
```

This checks proofs, explores three finite models and compares selected
observations with real Rust sessions. It also requires that a deliberately
premature confirmation fails for the expected reason. The models use only
Lean's standard library. Ordinary `cargo nextest run` runs a short recovery
example and an authority shutdown during a kick without Lean.

## What Lean proves

[Model.lean](Model.lean) describes one survivor's view of a button game.
All actual inputs are presses. A and B send 1, C sends 1, 3, 5, … and the
game predicts 0. Absence differs from a zero input. The removal itself is
part of the frame at the first tick without C.

`View.preserves` and `View.runSafe` establish that confirmation never
retreats or exceeds the number of known and issued inputs. The number of
speculative ticks stays within the prediction limit. Installing a cutoff
requires C's inputs all the way up to that cutoff. `View.stableHistory`
proves that no later step changes the buttons or membership at an already
confirmed tick. These results hold for any fixed prediction limit and any
finite list of local actions, even without the search's scheduling rules.
They prove local stability, not agreement across machines.

[Window.lean](Window.lean) considers one sender, a recipient missing inputs
and a donor with the missing suffix. `Window.valid` and `Window.retained`
work for any window size W and any finite sequence of sends, deliveries
and acknowledgments. If the recipient has R consecutive records and the
donor has D, then:

```text
D ≤ sent ≤ acknowledged by recipient + W ≤ R + W
```

So even if the donor runs ahead, every missing record from R up to D
lies within its last W. This remains true on every step of a transfer.
The recipient keeps the exact bytes of its last accepted input (or the
initial empty basis). The donor need not decode the records again. The
predecessor of the earliest retained record can be outside the window.
`Window.decodeSuffix` uses induction to show that decoding consecutive
intact records from the right basis recovers the original values, assuming
a single record decodes correctly. `actual i` in that proof means the
basis after i records, not the input for tick i.

These conclusions require truthful cumulative receipts, a send limit that
includes pending sends and delay padding, and uninterrupted retention by
the donor until the records have been copied. The two endpoints must have
been members from the start. Other recipients only further restrict sends.
Removing one of them does not invalidate the bound for this pair. A sender
must not stop accounting for a recipient that still needs earlier inputs.
The proof does not establish that Rust retains these bytes, that its codec
is correct or that changing membership preserves the assumptions.

[Plans.lean](Plans.lean) considers an instruction sent on authority input t.
It schedules departure at T = t + 2. If the client disappears before release,
the effective boundary is the earlier of T and the longest surviving frozen
confirmation F. `Plan.stable` proves that receiving the original instruction
later cannot move this boundary. No confirmed press or removal changes,
for any t and F, provided that the survivor's confirmation is at most F and
confirming input t requires receiving its instruction. This proof assumes
the surviving inputs are available. It does not provide them.

The script checks the transitive dependencies of the theorems against
Lean's `propext`, `Classical.choice` and `Quot.sound`. It does not assume a
solver result or admit unfinished proofs.

## The three-client game

[Search.lean](Search.lean) explores A (the authority), B and the loss of C.
The search issues at most two ticks per survivor, with prediction depth
one. It delivers C's first two packets separately and allows each survivor
to receive the other's latest sampled inputs. It can withhold either
traffic class, deliver datagrams during a batch or deliver one reliable
message at a time, in order within each direction. A lost authority link
ends the path. Only one batch can be outstanding on each machine.

The search checks 59,568 live states and 327,193 transitions, including
terminal observations. It compares both games' common confirmed history,
checks each actual press and removal, and keeps the worker's completed
history separate from issued work. A correction must restore the first
changed input, never a discarded snapshot. If the last speculative tick
needs correction, the search makes one more request before merging paths.
It checks 7,773 such batches but does not expand those extra states.

From each live state Lean also tries one schedule that finishes workers,
services both channels and asks for work in each of twelve rounds. Both
survivors must commit three matching actual ticks, beyond any original tip
or departure. This continuation permits up to four samples and four C
packets. It is a bounded experiment, not a proof of eventual progress.

### Reading a trace

Lowercase letters act on A and uppercase letters on B:

| Action | Meaning |
| --- | --- |
| `a` | Ask for work. In recovery this acknowledges completion without sampling. |
| `f` | Finish a batch and commit confirmed effects. |
| `p` | Deliver the other survivor's latest input packet. |
| `c` | Deliver C's next packet. |
| `d` | Tell A that C's reliable connection closed. |
| `r` | Deliver one reliable message from the other survivor. |
| `X` | Tell B that its authority connection closed. |

Under independent departure decisions the schedule `dafCPApafFR` let A
commit C's removal and B commit C's press for the same tick. Now `da`
freezes A. There is no batch to finish and no A packet for B. The directed
trace `0daCARFArrRafPAFpaf` keeps that order of loss, first request and
C delivery. B predicts A's input and learns about the loss while busy.
Neither game has confirmed C's press. Both commit C's removal at zero.

Prefixes `1` and `2` select longer traces with prediction depth eight.
C sends 1, 3, 5, 7, 9 and 11. One survivor gets only the first two inputs.
A always samples first, so at the loss its confirmation can lag by one.
When A is behind the cutoff is 6; when B is behind it is 5. A sixth
received but unconfirmed input cannot extend participation by itself.

## A second loss

[Recovery.lean](Recovery.lean) uses four participants. A and B survive.
D disappears and H may also disappear, even as the sole donor. This model
starts with the confirmation that will stand when each worker finishes.
It varies each confirmation from zero to two. A and B have that many H
inputs. H has its own two. Everybody has either their confirmed number of D
inputs or one more, with the extra chosen together. Two additional starts
exercise crossed receipt counts and the larger example below.

The search checks 15,539 states and 24,515 transitions. Before commitment,
losing H requires a new report from B. Earlier replies must have no effect.
The final report or upload forces immediate commitment if A now holds the
required inputs. Nothing can intervene on that internal step. Afterward,
losing H cannot undo D's decision. B must receive its repairs and the first
decision before applying the next preparation. D can leave at tick 5 and H
at tick 3 if only H had confirmed five ticks. Decision order does not imply
effective tick order.

This search counts contiguous records rather than modeling their contents.
It does not run new gameplay ticks between commitments. Reports and fetch
requests are grouped with their delivery, not modeled as byte queues.
The search checks for unfinished states with no progress except another
loss. A strictly increasing rank on every edge excludes cycles in this
finite graph. This requires eventual worker completion, a stable authority,
finite losses and reliable delivery with fair polling and queue drainage.
Waiting for a busy transport or discarding an obsolete message can leave
the abstract state unchanged. This is not a time bound or a liveness proof
for arbitrary Rust executions.

## Overlapping departures

D asks to leave. A assigns that decision to input 0 and a kick for H to
input 1. D supplies inputs 0 and 1, H supplies 0 through 2. The game removes
D at 2 and H at 3, whether or not it has permission to close their routes.

`Plan.explore` checks 61,731 states and 159,611 transitions. It tracks D,
H and a joint vote from all other participants. Each voter can learn the
instructions in order, receive the needed inputs in either order and vote
separately for each departure. A vote counts when the authority receives it.
No release is allowed during recovery. Releases follow decision order and
require every still-attached participant, including the leaver, to know the
instruction and have the required inputs. H can be ready everywhere first.
D can leave without ever learning H's plan. Once released, D no longer votes.

Each transition increases a rank counting knowledge, votes and route changes.
Every unfinished state can progress without another loss. This rules out
circular waits **between votes** in the model, not in the full transport.
Each input prefix is a flag that can become available independently. The
search assumes continued input production, delivery and acknowledgments
while attached. It does not model send-window backpressure, the FIFO arrival
of individual releases, or a guest closing before another hears about it.
It treats a recovery as one completion step after the losses. The separate
recovery graph checks transfers; the Rust schedules below exercise delayed
release and actual repairs when a scheduled client disappears.

## What Rust replays

[The test](../tests/model.rs) starts fresh sessions for each comparison.
For the three-client search Lean keeps one shortest path per state and
appends each enabled action. The test compares the endpoint of every row;
each nonempty action prefix has its own row. Two histories may reach the
same model state with different hidden Rust state. Only one continues.
The separate twelve-round service experiment runs in Lean, not in Rust.

After the path, A's and B's observations list sample count, known and
confirmed boundaries, pending restore tick, completed snapshot, departure
notice, issued frames, committed frames and recovery status. B also reports
authority loss. Each frame records the peer button, C's value (`-` if
absent) and the removal flag. To reproduce a mismatch run the check again
and look up the reported path using the table above. A failing graph count
or duplicate path is not a successful partial run.

Eight four-client cases compare selected projections rather than replaying
the entire recovery graph. `@before` and `@after` lose the only donor
mid-upload and mid-download respectively. They compare the visible input
boundaries during transfer and the two effective departure ticks on replay.
`@competing-before` and `@competing-after` give B the first of two inputs.
B reports before H but cannot supply the full suffix. H disappears just
before or after its final upload, changing which departures are irrevocable.
`@late-report` and `@late-data` hold a reply in the transport until after
A loses H. In `@two`, A must fetch both streams from B. In `@two-reversed`,
B must receive both from A. The recipient cannot resume after just one
stream arrives. Both tests check all four distinct input values and the
order of the two removals.

`@window` and `@window-reversed` delay one acknowledgment, first A's and
then B's. C cannot collect another sample or send new packets until both
acknowledgments arrive. Then a delay increase fills the entire window with
127 padded records and one new press. The lagging survivor must recover
them all using the first press as its decoding basis, without resampling
its stalled local input.

`@plans-0` through `@plans-4` lose D and H before release. The number is
A's frozen confirmation. B has neither stream. It knows only D's plan in
case 3 and neither plan otherwise. B receives recovery data and the decision
before the delayed authority inputs. The test checks the restore tick and
compares the first four corrected frames on both survivors: `+` is the exact
press for that client and tick, `L` is removal, `-` is absence.

In `@overlap`, B lacks D's final press. D never learns H's plan. Once B
receives the press and votes, A releases both in order. D and H shut down.
B's reliable notices stay queued for another 135 ticks. The test services
timers and gameplay datagrams, including retirement notices, so B can stop
waiting for ACKs from the closed routes. Both survivors must confirm beyond
the 128-input window before B receives either reliable release event.

`@target-last` withholds the kick instruction from D. D has already supplied
both inputs. B and H vote. The three numbers count A's release notices before
D learns of the kick, after D learns but before its vote arrives, and after
A receives that vote. Only the last step permits release.

`@vote-during-recovery` holds B's vote for D until H disappears and everyone
has received the preparation. This directed case delivers a vote already in
flight during the pause in the route search. In the recovery model's terms,
H now plays the part of the lost stream and D the extra survivor. A, B and D
freeze at 4, 3 and 3. D has supplied only two inputs, as scheduled. Its own
shorter stream must not prevent it from installing H's cutoff at 4.

After those four numbers the trace counts premature releases and records
notices on A, B and D in order (`H` for disconnection, `D` for permission to
close the kicked client's route). A waits for D's final report. Each guest
must stay frozen until it installs the decision and receive the release in a
separate, later FIFO message. The last number is H's removal tick in the
resumed games. The test observes installation through events and recovery
status, not by inspecting the commitment bytes.

`@checksums` holds back 131 reports. Gameplay continues, and the authority
must observe disagreements at exactly the most recent 128 snapshots. This
checks a queue boundary, not all checksum timings or comparison orders.

In total there are 335,125 comparisons. The test observes public batches,
events, queues and boundaries. It infers individual receipt counts, internal
operation numbers and retained bytes from the schedule and their effects;
it does not inspect the wire representation. It assumes correct routing,
honest senders, identical initial state and deterministic execution. It
omits arbitrary packet contents, general timer schedules, forced replay and tick
overflow. Neither the proofs nor the comparisons prove the Rust code.
