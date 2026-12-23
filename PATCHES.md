# ggrsx and GGRS

Derived from GGRS by Georg Schuppe and contributors under MIT OR Apache-2.0. The imported history starts from [caspark/ggrs](https://github.com/caspark/ggrs/commit/7802ee0b22b60d62a500bbf139806d7a156d7c36), based on upstream `6188763`. That revision fails `test_can_follow_host`: its spectator expects two players from a one-player host. The first import corrects the fixture. The later upstream update replaces it. This independently versioned crate is distributed via Git.

## Upstream source

- [gschup/ggrs `main` at `5ad0e63`](https://github.com/gschup/ggrs/commit/5ad0e634f98ddb7dd80aff9329a4b454e8945b45). This is not the 0.13.0 release tag.
- [Open PR #127](https://github.com/gschup/ggrs/pull/127) through [`b88c382`](https://github.com/gschup/ggrs/commit/b88c382d489a3bb3c5dec0ae0728723b80d757fe), including its tests. It bounds input decoding, checks queue acceptance before confirmation, and guards disconnects, spectator input, checksums and frame arithmetic. Local differences follow.

## Local design

The derivative drops spectator endpoints, late replay and spectator catch-up.
Each preconnected client owns one variable-sized input stream, independent of the number of people at that machine.
The input type owns prediction, authoritative padding and the decision to skip a fresh sample when reducing delay.
This replaces the old handle registry, queue ring and predictor configuration.

Provide monotonic time and authenticated source IDs from the application.
Service timers while stalled. Drain events and datagrams after each call.
Probe round trips using simulation ticks, never delayed input ticks.
The deterministic tests use generated delivery schedules with no sleeps or ports.

Simulation uses exclusive tick boundaries. A batch restores one snapshot and
runs consecutive inputs. Applications own their timeline, including offline
and lockstep sessions. Forced replay verifies only the unchanged prefix.
Compare peers' results only after the corresponding snapshot is confirmed.
An earlier departure that conflicts with confirmed history is a session error,
not a request to restore a snapshot that may no longer exist.

## Protocol fixes to retain when porting upstream changes

- Use the immediately preceding serialized input for each XOR delta. Keep one
  encoded window for all destinations. Retries need no separate ACK reference,
  even with initial delay, no ACKs or a round trip longer than simulation history.
- Bound RLE expansion before allocation, including on 32-bit targets. Validate
  the entire new suffix and trailing bytes before advancing receipt or applying
  an embedded ACK. A bad held packet must not poison a valid retry.
- Split at record boundaries. A large record can exceed the target, not the hard
  cap. Resending the full outstanding prefix trades bandwidth for simplicity.
- Reject stale and future RTT samples. Repeat distributed disconnect reports,
  keeping the earliest cutoff. The application authenticates routes and kicks;
  symmetric reports alone cannot resolve unequal delivery.
