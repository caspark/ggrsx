# Moving a game from GGRS to ggrsx

This comparison uses [GGRS at `5ad0e63`](https://github.com/gschup/ggrs/commit/5ad0e634f98ddb7dd80aff9329a4b454e8945b45).
If your game already owns its connections and saves its own world snapshots,
ggrsx lets you use both directly. If you rely on GGRS to connect players,
manage saved states through `GameStateCell` or support spectators, changing
libraries will take more than renaming a few calls.

## Starting a game

| What your game needs | GGRS | ggrsx |
| --- | --- | --- |
| A roster | Register each player with `SessionBuilder` and submit controls by player handle. | Give each machine a `ClientId`. Combine all the players on that machine into one input per tick. |
| A connection | Give the session a `NonBlockingSocket` and let it synchronize with the other players. | Connect the machines first. Your game checks who sent each packet and whether it belongs to this game. |
| A game loop | Call `poll_remote_clients` and `advance_frame`. In lockstep you can ask GGRS to wait briefly for inputs. | Use `Rollback` on the simulation side and `Network` with your transport. Each can make progress while the other is busy. |
| Spectators | Start a spectator session or allow spectators to join a game in progress. | There is no spectator mode. A new participant can catch up from a confirmed snapshot during play. |

For example, consider three people playing across two machines. With GGRS you
can give the two people on one couch separate local player handles. With
ggrsx their machine sends one input containing both sets of controls. If one
person puts down the controller, the game can remove that character without
disconnecting the machine. Both players share the machine's input delay.

## Collecting controls and changing delay

In GGRS you call `add_local_input` for each local player before advancing.
In ggrsx you pass a closure to `advance_tick`. Put the code that consumes a
button press inside that closure. The session may collect controls and then
stall. When you try again, it can use the same sample without consuming a
second press.

Both libraries let you change delay during play. The difference matters if
one input can mean “keep walking” and “fire once” at the same time.

- **Increasing delay:** GGRS repeats the last input to fill the gap. In
  ggrsx your `Input::pad` can keep the direction and clear the shot. Every
  machine receives these inputs, even in lockstep. `Input::predict` answers a
  different question: what should the game try while a remote input is late?
- **Decreasing delay:** GGRS drops inputs that fall in the removed frames.
  In ggrsx the game can reject a skip with `Input::can_skip`. The session
  waits for a fresh sample it can discard without losing a shot. Until then,
  `effective_input_delay()` can be higher than `target_input_delay()`.

## Running a correction

GGRS returns a sequence of `SaveGameState`, `LoadGameState` and `AdvanceFrame`
requests. The game carries them out in order, using the supplied state cells.
GGRS can also request saves less often when you enable sparse saving.

ggrsx returns a batch with one starting snapshot and a list of consecutive
steps. Your game owns the snapshots and saves one after every step. If the
prediction for input 8 was wrong and you have already run input 9, the game
restores snapshot 8, reruns input 8 to replace snapshot 9, then reruns input
9 to replace snapshot 10. That batch might also include a new input 10.
Only the new input advances the game clock.

GGRS's `confirmed_frame()` names the last confirmed frame. In ggrsx,
`confirmed_until()` names the first input *outside* that range. A value of
10 means you can commit effects through input 9 once the batch has run.
Deliberate replay holds that boundary back, so snapshot 10 is also the
oldest snapshot you need to keep.

## Checking results and pacing play

GGRS has a separate `SyncTestSession` for replay checks. In ggrsx, the same
`Rollback` works offline, online and in lockstep. Enable `SyncTest::Replay`
to rerun recent ticks, with or without checking the results. When a step
requests a checksum, submit it under the **resulting snapshot** before the
next advance. If you miss one, you can submit it and retry. If replaying
unchanged inputs produces a different checksum, `submit_checksum` returns
a `Desync`. Peer disagreements arrive through `Network::pop_event`. You
decide whether to stop playing.

GGRS can issue a `WaitRecommendation`. In ggrsx the game chooses how much to
slow down. `tick_advantage()` estimates how far ahead your simulation is in
ticks. A positive value means you are ahead of the slowest peer. The estimate
uses simulation progress, so adding three ticks of input delay does not make
your machine look three ticks faster.

## Sending packets and handling departures

GGRS offers a UDP socket and lets custom sockets exchange `Message` values.
ggrsx gives your transport bytes ready to send. The formats are incompatible:
all machines must switch together. If a relay adds its own header, subtract
that size from the packet limit. ggrsx can split a group of inputs across
packets, but a single input must fit in one packet.

A GGRS game can ask to disconnect a player handle. In ggrsx, a departure
ends the whole machine's input stream. Choose one machine to coordinate
membership and give each other machine a reliable, ordered connection to
it. Each guest sends gameplay datagrams to the authority, which forwards
inputs to the other guests. `Network::set_shortcut` lets a guest also send
copies of its own inputs directly to another guest.

`Rollback::online` returns a `Rollback` and a `Network`. Move all results
from `Network::drain_updates()` into one `advance_tick` call. Send any returned assignments straight
to `Network::apply`, even on a stall. After running the batch, send the
result of `take_progress()` the same way. Check for progress even if the
attempt returned no batch. `Rollback::offline` needs only an empty array of
updates and no network loop.

If `advance_tick` leaves `next_tick()` unchanged, `waiting_for_input(id)`
tells you whose inputs the simulation needs. `network_stats(id)` shows
the last contact with that client, including timing exchanges through the
authority. Only links to or from the authority report unacknowledged inputs.
The game decides when to warn players or close a connection.

Call `leave()` on a guest or `kick(id)` on the authority. The departing
machine stops playing immediately. Give the transport a chance to send
pending reliable notices before closing. If a guest disappears instead,
tell the authority with `connection_lost(id)`. Losing the authority or
having it leave ends play for everyone.

Survivors keep the longest consecutive run of actual inputs they received.
For example, one machine may have received a shot at tick 20 while another
missed it. The authority collects and forwards missing inputs, so both
survivors play the shot. If that was the last input, `MembershipChange::Left`
applies before input 21, including on replay. Networking can finish this
exchange during a replay or while simulation waits for more inputs.

## Adding participants during play

Enable `Options::joining` at launch. The authority can then call `prepare`
for a new connection while existing clients keep playing. Your application
transfers the selected world snapshot. The library supplies matching input
history, checks datagram delivery through the authority and announces
participation through an authority input. On the new machine use
`Network::join`, then `start_replay` after restoring the world. The same
rollback session continues into play.

A returning machine uses its original `ClientId` on a new connection. In
simulation, apply `Left` and `Joined` on the ticks that carry those changes,
including on replay. In the transport, retire old callbacks and buffered
messages before installing the new connection.

## Source and credits

ggrsx is an independent fork of GGRS by Georg Schuppe and contributors. It
retains the original MIT OR Apache-2.0 licenses and is distributed through Git.

The imported history starts at [caspark/ggrs `7802ee0`](https://github.com/caspark/ggrs/commit/7802ee0b22b60d62a500bbf139806d7a156d7c36),
based on upstream `6188763`. At that revision `test_can_follow_host` fails
because the spectator expects two players but the host has only one. The
first import corrects the test setup. The later upstream update replaces it.

That update used the `main` revision linked above, not the 0.13.0 release,
and included [PR #127](https://github.com/gschup/ggrs/pull/127) through
[`b88c382`](https://github.com/gschup/ggrs/commit/b88c382d489a3bb3c5dec0ae0728723b80d757fe)
with its tests. The PR bounded packet expansion, prevented confirmation of
inputs the receiver could not store, and corrected handling of disconnects,
spectator inputs, checksums and frame numbers near their limits. Local fixes
also let a sender retry inputs before the first reply and after a round trip
longer than the game keeps snapshots.
