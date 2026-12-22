# Local patches

## Upstream source

- Repository: `https://github.com/gschup/ggrs`
- Crate version: 0.10.2
- Base commit: `618876397c9eb9daafe0b69dadac63bce3478d39` (`v0.10.2-39-g6188763`)
- Patched fork: `https://github.com/caspark/ggrs`
- Vendored commit: `7802ee0b22b60d62a500bbf139806d7a156d7c36`

## Patches

- `695f7a838211c8b529b61baefa093954af03ce24` - Add configurable `InputPredictor` implementations so games can choose repeat-last, default-value, or custom prediction behavior.
- `79cdf98dc5774cfddbe66366c7448697bd8fb48a` - Remove GGRS's UDP synchronization handshake while retaining its public synchronization types for compatibility. Peer synchronization is handled outside GGRS before the session starts.
- `e39e4a06d05bf4e928eb44d43b3fea033ca738ff` - Remove the `Copy` requirement from `Config::Input` and clone inputs only where ownership requires it.
- `7802ee0b22b60d62a500bbf139806d7a156d7c36` - Make network input compression support inputs whose serialized sizes vary between frames, reject malformed size data without panicking, and add property tests for round trips and arbitrary input.
- Make returned `Drain` lifetimes explicit to satisfy current Rust's `mismatched_lifetime_syntaxes` lint without suppressing warnings, and remove upstream trailing whitespace required by repository checks.
- Omit upstream CI/community files, artwork, and stored proptest regression seeds from the vendored package payload.
- Isolate the vendored crate as its own workspace so its upstream tests can run from this repository without joining workspace-wide checks.
- Expose each local player's configured input delay and immutable frame-addressed buffered inputs. Presentation prediction uses these getters without mutating GGRS prediction state.

- Validate compressed input runs, frame ranges, status count and nested player inputs before changing the receive baseline, delivering input events or acknowledging the batch. Bound decompressed input to 8 MiB per packet. Wire encoding is unchanged.
- Keep input compression references at least `PENDING_OUTPUT_SIZE` frames behind the newest received input. Until an acknowledgment arrives, the sender can still use an older reference even when it is outside twice the prediction window. Discarding it stalls play on high-latency links.
- Backport TheSylex's [caught-up disconnect fix (upstream PR #119)](https://github.com/gschup/ggrs/pull/119), commit [`0cda022c7871806b89f81c493d303ee1bb26e70e`](https://github.com/gschup/ggrs/commit/0cda022c7871806b89f81c493d303ee1bb26e70e). The first disconnected frame is `last_frame + 1`; only replay it if it has already been simulated. Locally, also preserve the earliest pending correction when multiple players depart before the next advance. Use in-memory peers rather than the upstream UDP/handshake fixture.

These changes provide the input prediction hooks and transport behavior required by the game while retaining the exact dependency revision previously selected from the patched Git fork.
