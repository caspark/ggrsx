# Play a two-player game on one machine

Run these commands in separate terminals, in either order:

```sh
cargo run --example box_game -- 7000 7001
cargo run --example box_game -- 7001 7000
```

The first port belongs to the window you are starting. The second belongs to
the other window. Each game waits for the other before it starts its clock.

Use WASD to move the green box. Switch windows and you will see the same box
in blue. The terminals periodically print checksums for confirmed snapshots.
Both games should print the same value for the same snapshot.

Close one window to see the other report an interruption and then a
disconnect. Press Escape on the error screen. Restart both games to play
again.

## How the two games connect

[`link.rs`](box_game/link.rs) handles UDP. Each game chooses a number to
identify this launch and sends it repeatedly until the other game echoes it.
One window can start playing while the other is still waiting for a reply,
so both keep answering requests during play. Every gameplay packet names
both launches. A delayed packet from an earlier game cannot move a box in
the new game. This example trusts the other local process. The numbers do
not authenticate the sender.

## How the game handles rollback

[`main.rs`](box_game/main.rs) saves the starting world as snapshot zero.
When the session returns a batch of work, the game restores the starting
snapshot once and saves the world after each step. If a prediction was
wrong, the new snapshots replace the old ones. The game uses integer
coordinates so the results do not depend on either window's size or speed.

Each step says whether the game should submit a checksum for its result.
This example submits each requested result once and chooses to stop on a
checksum disagreement. A game that
computes checksums on a worker can recover from `AdvanceError::MissingChecksum`
by submitting the missing result and trying again. A `SessionFailure` ends
play even when the worker still has a result to return.
