# Two boxes over loopback

Run these commands in separate terminals, in either order:

```sh
cargo run --example box_game -- 7000 7001
cargo run --example box_game -- 7001 7000
```

Move your green box with WASD. The blue box belongs to the other window.
Each process waits for the other before creating a session. Close one window
to see the other report an interruption and then a disconnect. Press Escape
on the error screen. Restart both processes to play again.

The application retries a hello until the other process echoes its launch
token. It still answers retries after play starts. Each gameplay packet names
both launches, so traffic left over from an earlier game cannot move a box.
This trusts the configured loopback address. Tokens are not authentication.

`box_game/main.rs` shows the drive loop, integer simulation and snapshot timeline.
Restore once per batch and replace affected snapshots. Each step names its
resulting snapshot and says whether to submit its checksum. The terminals periodically print confirmed checksums for comparison.
The example displays operation errors and stops play. A larger integration can
retry `AdvanceError::MissingChecksum` after submitting the requested result.
`box_game/link.rs` handles the UDP envelope and readiness exchange.
