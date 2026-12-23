Run two terminals on the same machine:

```sh
cargo run --example box_game -- 7000 7001
cargo run --example box_game -- 7001 7000
```

Move the green box with WASD. The blue box is controlled by the other instance. The example trusts packets from the configured loopback address only. Real games need to authenticate peers.
