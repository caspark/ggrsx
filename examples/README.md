# Play with two or three windows on one machine

Run these commands in separate terminals, in either order:

```sh
cargo run --example box_game -- 7000 7001
cargo run --example box_game -- 7001 7000
```

To see two players continue after the third leaves, start these three
windows instead. Put the local port first, followed by the other ports:

```sh
cargo run --example box_game -- 7000 7001 7002
cargo run --example box_game -- 7001 7000 7002
cargo run --example box_game -- 7002 7000 7001
```

Each game waits for the others before starting its clock.

Use WASD to move the green box. Switch windows and you will see the same box
in blue. The terminals periodically print checksums for confirmed snapshots.
All windows should print the same value for the same snapshot.

The lowest port hosts the game. Press **L** in a guest window to leave.
The guest stops playing immediately and sends the host a leave notice.
Press **K** on the host to remove the guest with the highest remaining port.
The remaining windows keep any controls they already received, so the box
can move for a few ticks before disappearing. Press **L** on the host to end
the game for everyone.

Each window warns when it goes two seconds without an accepted UDP packet
from another player, counting from the start of play until the first packet.
The warning clears when packets resume. Silence alone never removes a player.

For an unexpected loss, close one guest window directly to see the other
players continue. Close the host instead to see the guests report that
they have lost the authority. Press Escape on the error screen to close the window.

## Run without windows

For automated runs, pass `--headless` to **every** process. In separate
terminals, run:

```sh
cargo run --example box_game -- --headless 7000 7001
cargo run --example box_game -- --headless 7001 7000
```

A headless client moves its box back and forth without opening a window or
reading the keyboard. It uses the same game clock, rollback, UDP and TCP as
an interactive client. Compare the `Confirmed` lines at matching ticks.

The game runs until the host ends play or you stop the processes. Ctrl+C
or terminating a process simulates a lost connection. Stop guests first
if you want the host to keep playing; losing the host ends guest play with
an error. In a manual game, an interactive host can also end the game for
headless guests with **L**.

## How the clients connect

[`link.rs`](box_game/link.rs) uses the same port numbers for UDP and TCP.
TCP carries membership messages and checksums. Each end sends a two-byte
length followed by exactly one message. A slow reader can delay a message,
but the game keeps rendering and exchanging gameplay inputs over UDP.

Each guest connects to the host over TCP. Once everyone is ready, the host
sends a fresh token. Each datagram carries that token, so a delayed packet
from an earlier game cannot move a box in the new one. This example trusts
the other local processes. The token does not authenticate the sender.

## How the game handles rollback

[`main.rs`](box_game/main.rs) saves the starting world as snapshot zero.
Each client runs both `Network` and `Rollback` in its game loop. It passes
new inputs and departures to `advance_tick` together and sends any local
assignments before running a batch, including when no new tick can run.
After the attempt, it passes completed progress back to `Network`.

When `Rollback` returns a batch of work, the game restores the starting
snapshot once and saves the world after each step. If a prediction was
wrong, the new snapshots replace the old ones. The game uses integer
coordinates so the results do not depend on either window's size or speed.

Each step says whether the game should submit a checksum for its result.
This example submits each requested result once and chooses to stop on a
checksum disagreement. If a game gets `AdvanceError::MissingChecksum`,
it can submit the missing result and try again. A `SessionFailure` ends play.
