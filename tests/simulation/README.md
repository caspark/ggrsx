# Running a game without a transport

`cargo nextest run --locked --all-features --test simulation` runs the fixed regressions and short Hegel campaign. To repeat a longer campaign, run from the crate root:

```sh
HEGEL_SEED=1199 HEGEL_DATABASE=disabled HEGEL_TEST_CASES=2000 HEGEL_STATISTICS=1 \
  cargo nextest run --locked --all-features --test simulation --no-capture
```

To run just the admission tests, add `admission::` as a filter. Do not rebuild the binary during a run. Hegel prints the drawn values and a `#[hegel::reproduce_failure("…")]` attribute for a reduced failure. Put it below the failing property's `#[hegel::test]` and run that test again. A link seed alone does not identify the settings or operations.

## What is checked

The tests drive the public sessions with real protocol bytes and a simulated monotonic clock. `model.rs` plans each player's commands, delay fills and allowed skips before the game runs. `play` folds ordered changes and controls into a world checksum. The reference executes without prediction. Each machine must agree with the reference at settlement, retain the snapshots needed for replay, and release effects only at confirmation.

`mesh.rs` and `client.rs` separate issuing a batch, finishing it and handing off assignments, progress and remote facts. `link.rs` tracks packet ranges and held receipts per direction. This driver exercises fixed starting rosters, frozen workers, transfer limits and simultaneous departures.

`admission/` adds registration during play. Each connection gets a new script, even when a stable ID returns. `game.rs` derives starts from authority commitments and fresh assignments, and checks decisions repeated in input runs. `traffic.rs` checks stream origins, deltas and markers. The network observer tracks history, direct deliveries, votes, sealed prefixes and repairs. It distinguishes recovery membership from permission to sample or play effects. A surviving guest can still use its old route until it receives `Stop` or `Reset`, even if the host has already registered a replacement. Each learner restores a pinned world at its absolute snapshot tick. Only the oracle keeps an unbounded log for comparison; the game actually retires snapshots.

The admission oracle uses the settings requested for the seat, not the connection index or restored session. It distinguishes issuing an announcement from handing it to the network: a loss between those steps seals zero records, and only the later handoff supplies an absolute end. It also distinguishes consecutive packet ranges offered, records accepted and facts consumed by the game. On committed routes the receipt statistic must stay within the offered prefix. A reversed burst checks the exact whole-packet boundary before and after timer service. The test controls encode a released button as one so that sending the first delta against a neutral input instead of an empty basis changes the bytes.

`admission/schedules.rs` jumps to the next worker, timer, packet or scripted operation. Reliable writes share a delivery fence only in one direction. The generated games vary 10–33 ms tick periods, 1–36 ms base one-way paths, jitter, loss, duplication, reordering, snapshot delay, backpressure, guest loss and worker pauses. A replay worker can make 2–10 attempts per ordinary period, stopping at participation or on a stall. A history of 1,024 ticks and 4 MiB covers these small controls; separate tests deliberately lose history at each limit. Generated offers allow 80 ticks of completed replay lag to cover slow acknowledgements and replay. After impairment ends, ordinary delivery and worker service resume. Both offers must finish and each continuing machine must confirm at least 96 ticks past the previous highest tip and both first transmitted ticks. The test bounds this recovery by 120 groups of 16 periods; it is not a proof of eventual progress.

## Interpreting stalls

The paired timing tests compare every incumbent's tip and stall timestamps with steady games of three and four clients. Path jitter depends on the directed link and absolute send time. Additional control traffic cannot shift the delay of a simultaneous gameplay send. Only generated faults use extra per-message variation.

`compare_every_continuing_clock_with_steady_play` allows four worst-case path round trips in ticks plus eight ticks of scheduling margin as announcement lead, uses the initial delay for the guaranteed prefix, and allows 64 ticks of replay lag. With no prediction, even an initial delay fill must arrive. With zero delay as well, a tick can require another attempt in ordinary play. The comparison checks for *additional* stalls rather than promising every attempt will succeed.

`completed_lag_changes_the_cost_of_entry` holds lead at six ticks and delays the snapshot for 40 periods. With twice-speed replay and a 64-tick lag cap, the learner commits 20 ticks behind and each incumbent stalls six extra times for its first transmitted input. With the cap reduced to six ticks, commitment happens later, four ticks behind, and there are no extra stalls. The tests print completed host/learner tips at commitment and the first real send tick and time. These are observations for the selected paths and schedules, not recommended settings.

The tests assume authenticated links, honest participants except in explicit rejection tests, bounded controls and a snapshot transfer that restores the selected world. They do not measure CPU cost, real network latency, transport authentication or memory allocated by an application deserializer.
