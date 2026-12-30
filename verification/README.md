# Checking rollback and network handoff

A stops accepting C's gameplay packets. A shortcut delivers C's press to B
before B learns of the stop. Can A remove C before that press? No. B uploads
the missing record before reporting its prefix. Even if B disappears before its report,
A keeps every consecutive record already copied. A survivor may have guessed
past the removal, but it must never undo a confirmed press or a departure.

## Run

Use stable Rust, `cargo-nextest` and Lean 4.35.0 (`verification/lean-toolchain`).
Only Lean's standard library is needed. From the repository root:

```sh
bash verification/check.sh        # CI, one simulated tick per survivor
bash verification/check.sh long   # two ticks, about 700 MiB of temporary traces
```

Both commands check theorem dependencies, finite searches, directed cases,
and Rust correspondence. The driver must reject a false confirmation,
a missing early departure and admission with invalid timing. It also accepts
reordered, relabeled fanout rows but rejects a different valid script even
when the row and script counts stay unchanged. A failed step, missing
witness or incomplete file fails the check. Without the script,
`cargo nextest run --test model` runs small examples only. On failure rerun
the same campaign. The interpreter identifies the row and action number.
To inspect a row, copy `$work/traces` (departure) or `$work/joins`
(admission) in `check.sh` before its temporary directory is removed.
For just the Lean admission checks, run `bash verification/admission.sh`.
An optional output filename (absolute path) and depth `1` or `2` keep the
admission rows for inspection. A third argument saves the trial schedules.

## Admission and rejoin

[Checking a join in progress](Admission.md) explains the additional proofs,
searches, 263 short or 541 long admission schedules and 243 trial and replay
schedules. They cover a learner that must repair another participant even
when the only copy beat its notice of commitment, overlapping admissions,
stale packets in both directions and reusing an ID while the old period is
still being resolved.

## What is proved

* [Model.lean](Model.lean): the two survivors always press 1; C presses
  1, 3, 5, …; a prediction is 0 and absence is distinct. For arbitrary
  prediction limits and finite local action lists, `View.runSafe` bounds
  speculation and `View.stableHistory` preserves every settled frame.
  `View.agreement` compares both histories at any commonly settled tick,
  **given a common covering end**. An open stream must have no more than
  that many records, and an installed end must equal it. The theorem does
  not assume that the two workers see the same number of inputs.
* [Recovery.lean](Recovery.lean): for any number of guests with fixed
  counts, `initial`, `preserves` and `complete` establish coverage of every
  remaining report by the host's prefix. Each FIFO data, report or loss step
  decreases a natural-number cost and cannot shorten the prefix. This
  models one source after sealing, with intact records, not the transport.
  `outstanding` relates a stale actual prefix and prediction bound to the
  earliest retained snapshot. For a voluntary departure, assume every
  guest's sealed prefix came from assignments already applied to the
  sender's network worker. If the declared applied count matches the host's
  count, `voluntary` establishes that this count covers every guest, and
  `irrevocable` preserves that exact host count across every recovery step.
  This argument does not cover false declarations.
* [Window.lean](Window.lean): while two peers require each other's inputs,
  let each lead be prediction limit + delay cap + 1 (the first stalled
  sample). Starting empty, `preserves` maintains the inequalities for
  assignments, acceptance, donation, receipts and buffered decode.
  `unacked` bounds both missing and unacknowledged records by the sum of
  leads, at most 510 with limits of 127. This requires truthful receipts,
  including a receipt covering the reverse prefix used to produce each
  newly decoded input. `retained` locates missing records in the donor's
  suffix. `decodeSuffix` assumes one-record correctness and the recipient's
  exact initial basis; it does not prove the codec.

The script checks transitive dependencies against `propext`,
`Classical.choice` and `Quot.sound`. These are model proofs, not proofs of
Rust, queue ownership or a general delivery guarantee. In particular the
receipt argument for a pair applies to two-way primary links. A forwarded
run or shortcut carries no reverse receipt. Neither `Window.unacked` nor
`Causal.live` by itself establishes a host relay retention bound.

## Bounded exploration

[Search.lean](Search.lean) keeps a shortest path per distinct state and
checks every enabled edge. Lowercase actions are at A and uppercase at B:
`a` asks for work using all delivered facts, `f` finishes a batch, `p`
delivers the latest peer burst, `c` delivers C's next burst, `d` loses C,
`r` delivers a reliable message and `X` loses the authority. C preproduces
as many inputs as the search limit. A and B predict at most one tick.
`Network` can receive packets while the game runs a batch. Each control
link preserves message order. Datagrams can arrive after sealing. A terminal failure ends that path. The search checks
actual presses, agreement, immutable ends and history, retained restore
points and publication against completed work. A final mismatch gets one
extra request before merging paths, without exploring its successors.

| Campaign | Live states | Edges | Extra corrections | Directed rows |
| --- | ---: | ---: | ---: | ---: |
| short | 2,934 | 11,389 | 3,550 | 84 |
| long | 108,240 | 542,534 | 31,136 | 84 |

From each live state a separate Lean-only continuation finishes workers,
services channels and attempts ticks for up to twelve rounds. It must commit
matching actual work beyond both initial tips. This tests one fair schedule,
not arbitrary fairness or elapsed time.

[Split.lean](Split.lean) separately explores 1,236 four-party removal states.
A stops D with no D inputs. B has three and can disappear at any point.
A has one B input. C can receive up to two inputs per source before its
Stop. All removals share one FIFO per direction on each guest's link.
Delivering a Stop queues the entire upload and report. The last report
or loss commits the end immediately and queues repairs before the commit
notice. Both Stops can arrive before C sends either report. D can end at
3 and B at 1 even though C installs D's decision first.

A second search explores 360 states starting at a matching Leave. D applied
exactly two inputs. A and B have both. C may receive zero, one or both
before Stop. A must publish once immediately. Guests must publish once at
Stop if caught up, otherwise at Commit. The check tracks Commit delivery
separately, including cases where B drops out after publishing but before
reporting.

In both searches every edge increases a rank. Every unfinished state permits
control service without another loss or gameplay packet. The check needs
eventual service of live links; delivery combines writer acceptance and
receipt. As a negative control, make D's report wait for B's. After `loseB D/C.stop B/C.stop`,
C's second report cannot bypass the first. The check requires a deadlock
there in the mutant and an enabled delivery in the real model.

Other projections cover 585 lockstep pair states with a held successor and
182/410/690 stale-worker states for prediction 0/1/8 with up to three issued
ticks. Discarding a held receipt must expose overflow in the 735-state
mutant. Other controls reject an omitted removal, a guessed press and an
extension after sealing. The separate projections are not a product search.

## Correspondence

The physical topology matters. In the two-survivor search, C enables a
one-way shortcut to B. A sees the upload, B sees the shortcut, and either
can miss it. The transport drops omitted datagrams, including A's relays;
it never strips records from mixed packets. A guest's receipt of a shortcut
goes to A, not the sender. B can therefore be the only donor, but its
receipt must not advance A's decoder.

[Fanout.lean](Fanout.lean) independently explores all orders of one upload,
its relay if accepted, loss, Stop and an optional shortcut. Each accepted
upload owes an immediate receipt and relay without another worker step.
There are five orders and three possible custody outcomes with the default
star. Enabling the shortcut gives 23 orders and adds B-only custody. Each
order checks the report, repairs, final end and continued worker agreement.
A two-player control and a first-fill race bring the total to 30. In
`@opening`, A acknowledges C's first 128 records before the transport polls
C for a shortcut. B must still decode the whole pass before A's relay, and
the relay must not publish any input twice. `capture` records every physical
destination on a poll; `batch` also checks section headers. Both preserve
FIFO within each link and ignore polling order across links.

In a `batch` observation, `;` separates datagrams and `+` separates sections
of one datagram. For example, `2:3:i1/0/0/.+c2/0/.` sends client 2 a single
packet on generation 3. It carries one input each from streams 1 and 2 at
tick 0. Each dot marks a record. `i` is the sender's own run, `c` a copy,
`t` a trial run, `a` a receipt and `r` a trial receipt.

[Trace.lean](Trace.lean) and [Directed.lean](Directed.lean) also construct
larger games from the actual samples, per-recipient counts and immutable
ends. Cases cover late data, stopped and busy workers, both 510-record repair
directions, overlapping donors, loss before and after commitment, simultaneous
removals, replay beyond prediction, retries, malformed data, sparse and queued
checksums, sealed senders, probe clocks and terminal notices. A held
129th record and its receipt must wait for a timer after a full 128-record
decode, or be discarded together if the route closes first. `@crossed`
starts with `dafCPApafFR`: B has C's press before learning of the loss.
Both games keep it. Projection searches are not replayed edge for edge.

`@download` and `@queued-download` lose a donor after the first repair.
The rest of the repairs and commit are in transport or still in `Network`,
respectively. Both must precede the new Stop. If the loss itself makes
an earlier decision possible, this implementation queues the new Stop
before the newly enabled download. The traces pin that writer convention;
other enqueue orders can also be safe. After button 11, `@delay-download`
raises delay to two and recovers 7, 7, 22 from A. `@delay-repair` raises it
to one and recovers 7, 22 from B. A shortcut cannot carry three records.

The `@window` rows reach 255 and 510 records through a full initial pass
of 128 records split across 64-byte datagrams. The `@ramp` rows increase
input delay by one per sample, using 96-byte targets so two distinct large
deltas fit. `@compact` keeps a 64-byte target, using the pad value during
the ramp. Both directions check asymmetric custody and recover all 510
records.

[Departure.lean](Departure.lean) pairs lockstep runs with identical packet
service and a blocked Report. Two assignments reach A. Applying the third
at D before Leave changes the wire declaration from 2 to 3 even though it
never travels in a packet. With a match A completes three ticks before the
report; otherwise it stops at two. A caught-up guest does the same. A guest
with neither input stalls at zero and needs repairs and Commit in both
runs. These are tick attempts, not latency measurements. In `@two-leaves`
two matching requests arrive before either Stop goes out. The host and
surviving guest must each publish both ends immediately on learning them,
then finish both exchanges without publishing either end again.

Separate `inject:sender:recipient:bytes...` actions deliver raw reliable
frames, including intentionally contradictory controls. A smaller or much
larger claim still lets a longer donor extend the host's prefix. A longer
guest prefix at a final Stop, extra data in either direction or a conflicting
Commit must instead yield `InconsistentRecovery`. The same injected data
also has to decode successfully during ordinary recovery. Final Stops for
kicks and losses must give `InvalidControl`.

In `@lagged-0` through `@lagged-2`, a guest missing input zero learns a
final end of one. A matching Commit without the input is `InvalidControl`.
One repair followed by Commit succeeds. A second consecutive repair before
Commit is `InconsistentRecovery`. With an ordinary Stop, `@ordinary-extension`
accepts both records and commits at two.

Each row is `label setup actions | observations`. Setup names authority,
target bytes, checksum interval and `id/prediction/replay` per client.
[The interpreter](../tests/model.rs) executes only the left side on real
`Rollback` and `Network` objects before comparing observations. `ask` and
`finish` queue assignments and progress. `apply` passes them to `Network`.
`finish:1:17:29` supplies distinct results in request order. A single value
applies to all requests. In `@corrected`, snapshot 1 changes from 3 to 17;
`@matching` must keep 3 without re-execution. Snapshot 2 has value 29 in
both. The test checks the transmitted tick and value, not just agreement.
`drain` records each accepted value and end and moves the updates into the
next inbox. `view` checks samples, known and confirmed boundaries, restore,
completed tip, waits, issued frames and committed frames. `#` means a checksum
was requested; `L` records a departure. `send` drains a burst, dropping
omitted routes; `>` delivers, `+` holds, `=` replaces held inputs, `~` drops
the first input packet and `?` flushes without inputs. `packet` delivers a
held burst. `take` checks a control header and queues its bytes; `receive`
delivers the FIFO head. One model step can require several calls. Stats,
events, timers and empty queues are observed separately.

The departure campaign expects 15,023 or 573,754 distinct schedules. The Rust test pins
the sorted multiset of token fingerprints, including observations but not
labels, whitespace or row order. Review changed obligations before updating
it. This detects accidental substitutions, not intentional forgery. The
model abstracts packet grouping, elapsed time, arbitrary input contents and
most internal queue state. Matching traces only establish agreement on
those executions, not a refinement proof.
