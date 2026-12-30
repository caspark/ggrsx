# Checking a join in progress

A commits to admitting D. The application has not even received the
admission yet. Can D help recover B's last command? Yes. D may be the only
survivor who received it. Can D already contribute a new command? No. That
requires a decision carried by an actual input from A, the authority.

Run [either verification campaign](README.md#run). Both check the proofs,
search for counterexamples and replay concrete schedules against Rust.

## Which history survives?

A snapshot at `S` precedes input `S`. The learner replays confirmed history
`[S,H)` and takes direct inputs from `H`, or the stream's first transmitted
tick if later. `H` is one common exclusive cut. Two sources might each have
a feasible cut but require 99 and 100 respectively. A sender must still have
the original bytes even if its existing peers have acknowledged everything.
An abandoned trial does not discard completed replay or rewind history
already sent. A new trial must earn its own receipts.

A marker on authority input `t` gives the first participating tick
`J = t + lead` and first transmitted tick `F = J + prefix`. Defaults on
`[J,F)` are actual inputs. D samples at `J`, even on a stalled attempt.
A final end `e` gives the half-open interval `[J,e)`. An empty interval has
neither membership event. A returning player must have a tick of absence.
The same public ID may refer to an old period in replay and a new local
period still waiting for its first sample.

* [Lifetime](Lifetime.lean) keeps every emitted packet in a ghost history.
  Induction over allocation, retirement, unrelated allocations and rearming
  proves that checking the larger endpoint serial, plus the trial number
  for trial packets, isolates either direction before **any** state change.
  Assume an authenticated session, fresh nonwrapping serials and exclusive
  lifetimes, including cancelled preparations. If 4 and its replacement 5
  may both open a link with 6, both tags are 6. Application callbacks must
  belong to the right connection object. A stream key on a continuing
  control link is a separate check, not a substitute for that ownership.
* [Participation](Participation.lean) derives the actual input, marker and
  changes at every confirmed tick for one period. Workers may complete a
  batch using an older view. Recomputing the rows still preserves confirmed
  history and agrees with another worker on their common confirmed range.
  This assumes an immutable authority stream, a common covering end and all
  repairs before installing that end. It does not select the end.
* [Credit](Credit.lean) bounds outstanding work until downstream drain, not
  merely delivery. Its catch-up bound assumes at most `v` new confirmed ticks
  per epoch and effective transfer plus replay capacity above `v` for the
  previous backlog. A healthy admission also needs a stable feasible round,
  sufficient archive and queue space, a verified snapshot, service of every
  link and worker, and a lag allowance large enough for that service. There
  is no guarantee of success on a timer or under permanent loss.

## Why the window still fits

For sender X let `o = max(H, F_X)`. A decoder at `o` is not a receipt.
[Peer::vote](../src/peer.rs) requires a direct cumulative ACK `a > o`,
except that a matching probe echo from an announced but still unstarted
stream permits `a = o`. The learner separately checks delivery, replay and
checksums. The authority takes the minimum `c` of votes capped at `H+255`.
A vote can be **below** a future origin. It limits timing, not the resend
cursor. For instance `H=1000`, `o=1300` and a successful probe give vote
1255, not 300 received records. A later ACK can increase the sender's
cursor without invalidating that conservative vote.

[Cut.bridge](Cut.lean) relates these quantities to [Causal.start](Causal.lean).
For `k = lead + prefix ≤ 255` the deadline is
`min(c+255-k, 2^32-1-k-1)`. At an eligible marker, `F ≤ c+255`.
At marker issue, A may fill up to 128 records starting at `t`. Another
sender either has only an earlier virtual origin or has not yet used input
`t`: prediction ≤127, delay ≤127 and the first stalled sample give a lead
of at most 255. Thus even earlier packets fit. A zero reverse receipt in
those bytes becomes the logical lower bound `F`, never evidence of a D
record. Until D knows its own origin the admission ceiling is `H+765`.
Afterwards the packet's saved receipt or `F` bounds forward progress.

`Causal.live` handles both directions, including the first D→X run, with
separate issue, ordered apply, pack, send, contiguous decode and ACK steps.
In particular, a held run uses the receipt packed with it. A reverse input
used for speculation must be covered by that receipt. Two leads give 510
records of sender and donor history. `donation` compares the final donated
end directly with a slow survivor, not by adding two distances to A. Assume
truthful receipts, matching bases and immutable records released while X
still depended on each survivor. These are count bounds, not a proof of
byte accounting, codec correctness or the Rust implementation.

## What is searched

[Explore](Explore.lean) checks the initial state, every changing edge,
strictly increasing ranks and named witnesses. Each finite graph is a
**separate projection**, not a product of all clients and queues. Erasing
stutters and excluding changing cycles gives no bound on elapsed time.
Checks for service continuations and deliberate blocking faults distinguish
productive terminal states from deadlocks in the modeled scenarios.

| Projection | States / edges | Scope |
| --- | ---: | --- |
| [Credit](Credit.lean) | 342 / 731 | Churn, frozen release and ordinary service |
| [Handover](Handover.lean) | 4,343 / 8,563 | `S=2`, cuts 4 then 5, one tick of credit, reordered deltas, eviction and stale evidence |
| [Preparation and commitment](Commit.lean) | 158 / 324; 25,140 / 66,546 | Disposable tail versus sole donor, overlapping losses and partial uploads |
| [Overlap](Overlap.lean) | 1,492 / 6,584 | C owes a report about old B; D and returning B can win in either order |
| [Assignment](Assignment.lean) | 810 / 1,591; 1,814 / 3,885 | Deadline 1225, delayed worker queues, stalls, skips and fills |
| [Replay](Replay.lean) | 24 graphs | Lead and prefix 0/1, 0–2 real records, prediction 0/2, repairs and busy workers |
| [Entry](Entry.lean) | 8 graphs | Target below, at or above prefix and first stalled samples |
| [Zero](Zero.lean) | 18 / 27; 30 / 47 | Announced and expired loss with zero reported records |

In the commitment graph, A receives D's first record independently of B.
The original player B needs the deciding datagram to accept D's gameplay:
Arm and Won do not install D's receive origin. Stop seals the route but can
supply the origin for a repair. One witness delivers D's input to A, loses
D, then delivers the repair and Commit to B before B sees the marker. In
another, B learns the marker and uploads the only copy to A. The graph
tracks one real D record beyond its defaults and two possible extra C
records. It combines B's upload with its report and tracks receipt of the
repair separately from Commit. These are network decisions; the replay
projection separately checks when simulation can use them.

[Seed](Seed.lean) compares 126 snapshot projections with changes inferred
from adjacent rosters, including an end exactly at `S`, exact one- and
two-tick gaps, a pending decision and an empty period. The runner also
checks 144 cut intersections, all 24,640 valid timing budgets, 288 queued
solo groups, 64 named graph faults and six seed faults. A fault must reach
the intended discrepancy, not merely fail to run.

## What is replayed

[Joins](Joins.lean) writes 254 short or 532 long schedules. These are not
one Rust execution per graph edge. [JoinTrace](JoinTrace.lean) rebuilds the
button game from the prefixes visible to each worker and remembers markers
separately from button values. A missing decision can require rollback even
when the predicted button matched. The [interpreter](../tests/model.rs)
executes setup and actions without the label or comparison data. Setup adds
`!ticks` for the joining archive. `join` allocates a fresh network; `restore`
starts its permanent game. `retire` discards that connection's ordered queues,
not old datagrams. `udp` pops actual bytes; `save` retains a copy for later
`duplicate`. The observer parses headers and frame boundaries; the receiving
network decodes payloads. It checks contacts, link counters and timestamps,
queues, drain facts, events and sticky errors as well as worker views.

* [Joining](Joining.lean) exercises delayed restoration, checksum submission
  and mismatch, cancellation, eviction, and a reset where both the delayed
  burst `[2,3)` and its ACK 3 fit the new round. The long run varies replay
  distance and lead. Both orders of Won and the deciding packet must work.
* [Returning](Returning.lean) saves real inputs and ACKs both ways across
  reuse. A solo survivor closes synchronously. The replacement sees old
  input 1 via a closed tail at cut 1 or via replay at cut 2. In a separate
  precommit loss a learner's unique copy cannot extend the old period.
* [Concurrent](Concurrent.lean) holds the losing Ready, refreshes the mesh,
  checks a future origin by probe and echo, then lets the second winner
  sample first. [Boundary](Boundary.lean) checks lockstep retries and a
  marker on the first pad at the deadline. The sender stalls at 510
  unacknowledged records and drains them with one cumulative ACK.
* [Zero](Zero.lean) enumerates all 21 marked and 67 expiry orders in its
  bounded graph, varying prefix and whether a marked assignment was already
  queued at loss. Stop without an origin means **zero transmitted records**
  even if the marker arrived first. Report and Commit stay zero. Publish
  one absolute end only after both announcement and recovery, or consume
  Absent silently. Check each handoff and continue both survivors through
  five confirmed rows. Other schedules cover a replacement preparing before
  the old report, a committed sole donor before its own announcement, and
  repairs overtaking the marker. Three directed schedules also check:
  * B predicted the right button at 1 but missed the decision for an empty
    period starting at 2. Its next batch must restore 1, not 2.
  * With D still connected, applying the queued unmarked input at the last
    eligible tick (1) kicks D. Check the closed route, events, zero-count Stop,
    Report, Absent and Commit without a departure request.
  * B rejects D's input before the deciding datagram, then accepts the very
    same bytes after it. A missed the packet, so B must donate it on Stop.

  Each schedule continues through five matching confirmed survivor rows.

The harness uses small button values, supplied checksums, fixed worker
settings per script and in-memory transport. It does not transfer an
application world, simulate a real clock or prove arbitrary-roster progress.
The sorted action-and-observation fingerprints guard reviewed obligations;
changing labels or reproducing the row count alone cannot replace them.
