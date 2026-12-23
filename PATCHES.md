# ggrsx and GGRS

Derived from GGRS by Georg Schuppe and contributors under MIT OR Apache-2.0. The imported history starts from [caspark/ggrs](https://github.com/caspark/ggrs/commit/7802ee0b22b60d62a500bbf139806d7a156d7c36), based on upstream `6188763`. That revision fails `test_can_follow_host`: its spectator expects two players from a one-player host. The first import corrects the fixture. The later upstream update replaces it. This independently versioned crate is distributed via Git.

## Upstream source

- [gschup/ggrs `main` at `5ad0e63`](https://github.com/gschup/ggrs/commit/5ad0e634f98ddb7dd80aff9329a4b454e8945b45). This is not the 0.13.0 release tag.
- [Open PR #127](https://github.com/gschup/ggrs/pull/127) through [`b88c382`](https://github.com/gschup/ggrs/commit/b88c382d489a3bb3c5dec0ae0728723b80d757fe), including its tests. It bounds input decoding, checks queue acceptance before confirmation, and guards disconnects, spectator input, checksums and frame arithmetic. Local differences follow.

All peers must use the same wire format. Upstream `main` sends the delta reference frame explicitly. PR #127 uses `u32` input lengths. These changes support resends before the first ACK, long round trips and variable-size inputs larger than 64 KiB.

## Local changes

- `SessionBuilder::with_preconnected_peers()` skips the UDP handshake for remote players. Direct Connect and Matchbox already establish peer identities before play. The default UDP path still synchronizes.
- Use Postcard instead of bincode for player inputs and the built-in UDP socket. Each frame contains one value per handle in ascending order. Decode them sequentially because the encoded lengths can differ. An empty initial XOR reference is equivalent to any number of zero bytes.
- `Config::Input` requires `Clone` but not `Copy`. `InputPredictor` borrows the previous input. Game inputs own variable-size player lists and commands. The queues and sessions move inputs where possible and clone them when they must retain a copy.
- P2P and sync-test sessions expose `input_delay` and `local_input_for_frame`. Presentation can inspect accepted local inputs without changing prediction state.
- When `InputQueue::discard_confirmed_frames` retains only the newest input, set `tail` to `prev_pos(head)`. Upstream sets `length` to one but points `tail` at the next write slot. Our `local_input_for_frame` uses `tail` and `length`, so it misses the retained input. Upstream prediction reads `prev_pos(head)` directly.
- Expose `set_input_delay` on sync-test sessions too. For increases, fill only the gap beyond accepted inputs. Use the predictor so local and remote queues get the same inputs without repeating one-shot commands.
- `set_input_delay` takes a `DelayReduction` policy. `Immediate` preserves upstream's unconditional drops. After the first input, `WhenSkippable` waits for ticks where `InputPredictor::can_skip` returns true. Each such tick removes one tick of delay. The default never skips. `target_input_delay` reports the requested delay while `input_delay` reports the effective delay.
- The codec borrows delta references and decodes checked RLE runs in one pass. It allows 8 MiB of input data plus length prefixes instead of PR #127's 1 MiB stream limit. It checks the frame count during expansion into frames and uses checked slices on 32-bit targets. Keep the variable-size round-trip and arbitrary-byte property tests.
- Keep the blank reference until the sender uses a real reference. With input delay, the first 128 inputs can extend past frame 128. The resend test drops every ACK through the full window.
- Validate connection status, frame ranges and all new player inputs before applying the embedded ACK, changing the receive baseline or delivering input events. Reject trailing input bytes. A bad batch must not affect a valid retry.
- Ignore RTT samples from the future or older than the disconnect timeout. These samples can distort time synchronization.
- Keep the earliest pending disconnect correction so one replay covers all departures before the next advance. The in-memory disconnect tests also exercise preconnected peers.
- Keep this crate in its own workspace so its tests and example dependencies stay outside game builds. Omit upstream CI, community files and artwork. Remove trailing whitespace for repository checks.

The derivative drops spectator endpoints, late replay and spectator catch-up.
