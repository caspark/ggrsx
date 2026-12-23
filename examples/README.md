Run two terminals on the same machine:

```sh
cargo run --example box_game -- 7000 7001
cargo run --example box_game -- 7001 7000
```

Move the green box with WASD. The blue box is controlled by the other instance. The example trusts packets from the configured loopback address only. Real games need to authenticate peers.

Each instance owns a small timeline. If a prediction changes, restore once
and replace the affected snapshots. A replay alone does not move the clock.
The example exchanges checksums of confirmed positions every 60 ticks.
