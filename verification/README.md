# Recovering inputs when a client leaves

The model calls an input confirmed once it has been simulated with actual
inputs through that tick. The exhaustive search uses no deliberate replay,
so this is also the prefix before `confirmed_until()`. A game that deliberately
replays recent ticks must keep those snapshots even when all inputs are final.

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
or departure. The limit of four applies to the simulated tip and the
accepted C prefix, not the number of packets. While a game ignores C
(frozen or removed), repeated attempts to deliver the same next input
can leave the model unchanged. The continuation need not fit in the Rust
packet queues. This is a bounded experiment, not a proof of progress.

### Reading a trace

The short labels in the three-client search describe the path. Lowercase
letters act on A and uppercase letters on B:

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
The search admits either stream first and requires a complete donor
without selecting one. A printed path such as D then H need not be a
legal FIFO execution. The corresponding Rust schedules select the donor,
check the transfer headers and require H (ID 2) before D (ID 3). At each
mapped edge Lean compares every node's two input prefixes and confirmation
with the separate button game, even for speculative inputs after restart.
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

The directed games queue requests until an authority input is assigned.
Each machine uses its own received authority and target prefixes to decide
when to vote. A counts its own readiness locally. Other votes pass through
the sender queue and the transport before they count. Lean projects both A
and B into the joint voter, checking each release against the voting graph.
While that graph pauses voting during recovery, the directed games also
check the voter transition for an already queued vote arriving during
recovery. It cannot release anyone before commitment.

## What Rust replays

[Lean](Trace.lean) writes one row per comparison:

```text
label setup actions | observations
```

[The test](../tests/model.rs) creates fresh sessions, executes the actions
and then compares the recorded results with the right side. The label is
for identifying a failing row and detecting duplicates. It never selects
what to run. Setup gives the authority ID, packet target and checksum
interval, followed by `id/prediction/replay` for each machine. Zero disables
checksums or deliberate replay. For example, this row asks client 7 for work
with no remote inputs and checks the unconfirmed batch:

```text
first 7:1200:0:7/1/0:9/1/0 ask:7:3 view:7 | 1:0:0:0:0:0:7=3,9=0,;:
```

- `ask:i:value` offers a button to `advance_tick`. Only calls to the input
  closure count as samples. `finish:i:checksum` completes an outstanding
  batch, submits requested checksums and commits confirmed effects.
- `send:i` drains datagrams in order. Append `:>j` to deliver to j, `:+j`
  to hold, `:=j` to retain only the latest, or `:~j` to deliver all but
  the first (requiring a suffix). Each requires actual input traffic.
  `:?j` and `:*j` deliver or hold an optional flush with no inputs;
  `:!j` requires exactly one acknowledgment. Omitted routes drop traffic.
  `packet:i:j` delivers one held datagram; `drain:i:j` delivers all.
- `pop:i:j` takes a reliable message into the transport. `receive:i:j`
  delivers one from that link's FIFO. `take:i:j` also records the popped
  message kind and routing fields. A blocked writer does neither.
  `empty:i:j` and `quiet:i` require no reliable message or no datagram,
  respectively. `unacked:i:j` records the send backlog from network stats.
- `kick`, `leave`, `lost`, `delay` and `timer` call the corresponding
  session operations. The first argument names the machine. Timer calls
  move the network clock to an absolute time in milliseconds.
- `events:i` polls through the end of the event queue or a terminal
  failure. `view:i` records sample count, known and confirmed boundaries,
  pending restore tick (`-` for none), completed snapshot, recovery flag,
  issued history and committed history. A frame lists `id=value` inputs,
  then `Lid` removals in simulation order, `#` for a checksum request and
  `;` to end the frame. Missing clients differ from predictions of zero.

For the three-client search Lean keeps one shortest path per state and
appends each enabled action. Each nonempty prefix has its own row comparing
both survivors at the endpoint. After each move Rust checks the events
and probes both modeled empty reliable queues when applicable. In
particular, Prepare alone must not report an unfinished batch.
Different paths to the same model state can have different hidden Rust
state. Only one continues. The twelve-round service experiment runs only
in Lean.

For the directed schedules, Lean also checks intermediate observations
within a row. The larger button games track the actual samples and how
much of each stream a recipient knows. They reconstruct the whole timeline
from those prefixes, predict zero and find the first changed frame by
comparing histories. This gives the expected restore tick and batch on
every request. An uninterrupted burst delivers the available prefix;
holding a burst or leaving a gap does not extend it. `@hold-first` holds
press 11, drops press 12, then delivers the held data. Only press 11
is known. `@hold-both` holds both bursts and confirms both presses. Lean
tracks the held prefix per link, not individual bytes, ACKs or timing
probes. Only the window cases model the sender's capacity
constraint. The directed schedules check selected moves from the recovery
and voting models, not every path through either graph.

To reproduce a failure run `bash verification/check.sh` again. The test
reports the path and action number (starting at 1 after setup). To inspect
the raw rows, copy `"$work/traces"` after the `Search.lean` command in the
script, before its temporary directory is removed. A partial file fails
the coverage check even if all its comparisons match.

In `@replay-afCPAFpdRaArrRrRafPAF`, B deliberately replays one tick.
Before C disconnects, B has finished tick 0 with all actual inputs, but
`confirmed_until()` is 0 because B still needs snapshot 0. A lacks C's
press. Lean uses the full simulated prefix to choose the cutoff and
recover the press, then applies the replay window to B's visible boundary,
restore tick and committed effects. Rust checks the two boundaries before
the loss and both histories after recovery, including C's removal at tick
1. This one schedule does not model replay scheduling or checksum
verification in the search.

Eight four-client cases compare selected projections rather than replaying
the entire recovery graph. `@before` and `@after` lose the only donor
mid-upload and mid-download respectively. They compare the visible input
boundaries during transfer and the two effective departure ticks on replay.
`@competing-before` and `@competing-after` give B the first of two inputs.
B reports before H but cannot supply the full suffix. H disappears just
before or after its final upload, changing which departures are irrevocable.
Unsent data on H's closed link cannot arrive. Two additional defensive
probes (`@defensive-closed` and `@defensive-closed-competing`) deliberately
feed the final upload after EOF and require it to have no effect.
`@late-report` and `@late-data` instead hold a reply on B's still-open
link until after A loses H. The old receipt alone cannot complete the
report. Rust must emit both replacement receipts before Frozen.
In `@two`, A must fetch both streams from B. In `@two-reversed`,
B must receive both from A. The recipient cannot resume after just one
stream arrives. Both tests check all four distinct input values and the
order of the two removals.

`@window` and `@window-reversed` delay one acknowledgment, first A's and
then B's. C cannot collect another sample or send new packets until both
acknowledgments arrive. Then a delay increase fills the entire window with
127 padded records and one new press. In `@window`, A receives every packet
of the fill except the first. In `@window-reversed`, B misses the whole fill.
Neither delivery advances the contiguous prefix that Lean tracks. Both
recipients must recover all 128 inputs using the first press as the decoding
basis, without resampling the stalled local input.

`@plans-0` through `@plans-4` lose D and H before release. The number is
A's frozen confirmation. B has neither stream. It knows only D's plan in
case 3 and neither plan otherwise. B receives recovery data and the decision
before the delayed authority inputs. The test checks the restore tick and
compares the exact inputs and removals in the corrected histories on both
survivors, including their first four confirmed frames.

`@decision-before`, `@decision-during` and `@decision-after` vary when B
receives the authority inputs containing H's kick. Before Prepare, B learns
the stop and queues a vote that can still arrive during recovery. Between
Prepare and commitment, B accepts the inputs but cannot learn a new stop
for H. Its known prefix stays at two, not four. After commitment the late
kick cannot move H's removal. Neither late arrival may trigger a vote.
In `@decision-unrelated`, D disappears instead. B must still learn H's
stop during recovery and vote after installation.

In `@overlap`, B lacks D's final press. In `@authority-last`, A lacks it
even after all remote votes for D arrive. Lean tracks A and B's readiness
together. Rust checks both delivery orders against the same history. D never
learns H's plan. Once everyone has D's inputs and A has all votes for D,
A releases D then H in decision order. D has the higher ID, so simultaneous
removals in the recovery cases instead list H then D in simulation order.

D and H shut down after release. B's reliable notices stay queued for another
135 ticks. The test services timers and gameplay datagrams, including
retirement notices, so B can stop waiting for ACKs from the closed routes.
Both survivors must confirm beyond the 128-input window before B receives
either reliable release event.

In `@lagging-leaver`, H knows both plans but lacks D's final press.
Even though H is leaving next, A cannot release D while H waits for the
press or while H's vote is in flight. Receipt of that vote releases D.

`@target-last` withholds the kick instruction from D. D has already supplied
both inputs. B and H vote. The test polls A for release notices before
D learns of the kick, after D learns but before its vote arrives, and after
A receives that vote. Only the last step permits release.

In `@vote-during-recovery`, B's writer is blocked when H disappears. B's
session must keep its queued vote for D through preparation. A receives the
vote during recovery. In the recovery model, H plays the part of the lost
stream and D the extra survivor. A, B and D freeze at 4, 3 and 3. D has
supplied only two inputs, as scheduled. Its shorter stream must not prevent
it from installing H's cutoff at 4.

In `@kick-after-commit`, B's vote is already in flight when H disappears.
It reaches A at the same point. D supplies the same two inputs but still lacks
A's first datagram, so it freezes at 0. D must accept the reliable decision
for H before learning its own kick. When A's inputs arrive, D applies its
removal at tick 2 without sampling again and votes for release.

Both traces check for premature release and record notices on A, B and D
in order. A waits for D's final report. Each guest must stay frozen until
it installs the decision and receive the release in a separate, later FIFO
message. Both resumed games must remove H at the recovery cutoff. The test
checks the commitment fields and observes installation through events
and recovery status.

`@checksums` holds back 131 reports. Gameplay continues, and the authority
must observe disagreements at exactly the most recent 128 snapshots. This
checks a queue boundary, not all checksum timings or comparison orders.

There are 335,137 comparisons: 327,193 graph edges, 7,773 extra corrections,
18 prefixes of the former disagreement, 62 and 60 six-tick prefixes and
31 other directed rows. These give 335,118 distinct scripts: three early
prefixes also occur in the graph and both six-tick schedules share their
first 16 prefixes. The script requires completion of all three searches,
their witnesses and the model controls. In addition to counting rows and
distinct scripts, Rust checks a fixed fingerprint of the sorted multiset
of setup, action and observation tokens for each row. Relabeling, changing
whitespace and reordering rows leave it unchanged. A different valid test
cannot simply replace a required case. This detects accidental changes;
it does not authenticate the file. Review changes to the covered paths
and expected observations before updating the fingerprint.

The test observes public batches, events, queues and boundaries. It reads
selected Postcard headers, including receipt counts and operation numbers,
but checks the actual input values through issued batches, not by decoding
repair payloads. The three-client search uses message effects rather than
inspecting those control headers.
It assumes correct routing, honest senders, identical initial state and
deterministic execution. It omits arbitrary packet contents, general timer
schedules and tick overflow. Neither the proofs nor the comparisons prove
the Rust code.
