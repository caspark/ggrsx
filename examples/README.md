# Play boxes on one machine

Start a game in one terminal:

```sh
cargo run --example box_game -- 7000
```

Move the green box with **WASD**. After a few seconds, join in another
terminal. Give `--join` your own port first and the host's port second:

```sh
cargo run --example box_game -- --join 6999 7000
```

The new window downloads the world and catches up. The first box is blue
there. Port 7000 still hosts. To see two more players prepare at once,
start these together while the first two play:

```sh
cargo run --example box_game -- --join 7001 7000 &
cargo run --example box_game -- --join 7002 7000
```

Press **L** in a guest window to leave, or **K** on the host to remove
the guest with the highest port. Other windows keep playing. They apply
any final controls they recovered, so the box can move for a few ticks
before disappearing. Once the host prints `Left`, repeat that guest's
`--join` command. The same port identifies the same client, with a fresh
box and fresh controls. Up to eight clients, including the host and
pending joins, can share a game. You may briefly see more than eight boxes:
a departing player can still have controls due after another player takes
the free connection slot.

A warning appears after two seconds without contact with a player.
Contact includes timing messages that pass through the host. Silence
alone never removes anyone.

Close a guest window directly to try a connection loss. If you close the
host window, the guests report loss of the authority. Press Escape to close
an error screen. Press **L** on the host to end the game for everyone.

## Start together

To wait for a starting roster before running tick zero, list every port,
local first. Run one command per terminal, in any order:

```sh
cargo run --example box_game -- 7000 7001 7002
cargo run --example box_game -- 7001 7000 7002
cargo run --example box_game -- 7002 7000 7001
```

The lowest **starting** port hosts. You can still use `--join` to enter
later, including to return after leaving.

## Optional direct copies

By default, guests exchange packets only with the host. The host distributes
the inputs. No guest needs a connection to another guest to join or play.

To try a direct path, start the host on 7000 and a guest on 7001.
In another terminal, join as 7002 with `--direct 7001`:

```sh
cargo run --example box_game -- --join 7002 7000 --direct 7001
```

Guest 7002 still sends its inputs to the host. It also sends copies by UDP
to guest 7001. Either copy can arrive first, and ggrsx ignores duplicates.
If 7002 leaves, 7001 can supply inputs it accepted before the host got
them. If the direct path fails, delivery through the host continues.

The option affects only the sender. Guest 7001 needs no flag to receive
copies. You can also use `--direct` with a starting roster. Repeat it for
each destination, up to six other guests. If a guest leaves and returns
on the same port, the sender resumes direct copies.

## Run without windows

Pass `--headless` to **every** process in automated runs. For example,
run these in separate terminals:

```sh
cargo run --example box_game -- --headless 7000
cargo run --example box_game -- --headless --join 7001 7000
```

Headless players move back and forth without opening a window or reading
the keyboard. Both modes use the same game loop. Look for `Restored` at a
recent snapshot, then `Playing from` and `Joined` at the first participating
tick. Compare `Confirmed` checksums at matching ticks. Ctrl+C simulates a
lost connection. Stop guests first to keep the game running.

## How it works

[`link.rs`](box_game/link.rs) uses loopback ports as client IDs. Each guest
connects to the host over TCP and binds its own UDP port. The host sends a
fresh game token over TCP. Every UDP datagram carries that token to filter
out earlier games. Within a game, ggrsx rejects stale packets after a port
returns. This example trusts local processes. Neither the port nor the token
authenticates a player.

`Network::pop_datagram` names the next destination. The game sends each
packet there once. On receipt, it passes the UDP sender to
`Network::receive_datagram`, even if the packet carries several players'
inputs. The library handles distribution and retries. The example calls
`Network::set_shortcut` for each requested guest port before it sends
packets. The setting takes effect once both guests commit to the game.

[`channel.rs`](box_game/channel.rs) keeps one partial TCP frame in each
direction per connection. A kind byte and two-byte length precede each
payload. A full control message can use all 65,535 payload bytes. The host
sends the world in one small frame after pending control traffic. If the
snapshot exceeds 256 bytes, the host cancels that join and play continues.
The game limits work per connection each frame. The host cancels unfinished
preparations after 30 seconds. A slow reader can delay its own messages
without holding up the other sockets.

[`world.rs`](box_game/world.rs) saves the world before each tick. The host
pins an encoded copy of the confirmed snapshot selected by `Network::prepare`
for that connection. Ordinary rollback snapshots can still expire. The host's
network keeps up to 3,600 ticks or 8 MiB of history, whichever fills first.
A newcomer verifies the world version, tick and checksum, restores the world
and starts replay at that tick. A failed join can retry on a new connection.

[`main.rs`](box_game/main.rs) gives `advance_tick` all pending updates and
a closure to sample controls. It sends assignments before simulation, even
on a stall. Each batch restores its starting snapshot once. Every step
applies joins and departures before movement, replaces the resulting
snapshot and submits any requested checksum. The game publishes completed
progress after each attempt and reports confirmed changes once, skipping
historical effects. A checksum disagreement stops play.

The game targets 60 ticks per second. A newcomer can run up to 16 attempts
per frame until it reaches participation, yielding sooner if it runs out of
inputs. The host allows 16 ticks of replay lag for routing and frame timing
on loopback. It announces a join three ticks ahead (50 ms) and guarantees
three ticks of neutral controls, matching the input delay. A box joining at
100 first samples controls at 100, for tick 103. These are example budgets
for fast local connections, not guarantees against stalls.
