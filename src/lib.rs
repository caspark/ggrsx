//! ggrsx lets a game simulate a tick before every player's controls arrive.
//! If the real controls differ from a prediction, the game restores a saved
//! state and runs the affected ticks again. This is called rollback.
//!
//! Each machine runs one [`Session`] and supplies one [`Input`] per tick for
//! everyone playing on that machine. The application connects the machines
//! before play. They must agree on the authority, client IDs, starting state,
//! tick rate, input format, protocol version and packet limits. Use the same checksum
//! interval to compare results. Each machine can choose its own input delay,
//! prediction limit and replay settings.
//!
//! # Running a game
//!
//! 1. Choose one machine as the membership authority. Every pair exchanges
//!    gameplay datagrams. Each guest also needs a reliable, ordered connection
//!    to the authority. For offline play, the local machine is the authority.
//!    Create the session and save snapshot zero, the state before input zero.
//!    Reserve room for [`Session::required_snapshot_count`] snapshots.
//! 2. Deliver messages with [`Session::receive_datagram`] and
//!    [`Session::receive_reliable`]. Check the original sender even when a
//!    relay forwards the bytes. Reject messages from previous games.
//! 3. Call [`Session::handle_timeout`] when [`Session::next_timeout`] is due.
//!    Use elapsed time from the same local clock for arrivals and timers.
//!    Keep doing this while waiting for inputs or running a simulation batch.
//! 4. When a tick is due, ask [`Session::advance_tick`] for work. Pass a
//!    closure so the game only consumes controls when it needs a fresh sample.
//!    If there is no work, wait for more input or the next deadline.
//! 5. For each batch, restore its starting snapshot once. Run every step in
//!    order and save the resulting snapshots. Submit any requested checksums
//!    before asking for more work. Only a new tick moves the game clock forward.
//!
//! After each group of packets, timers or simulation updates, read events with
//! [`Session::pop_event`] until it returns `Ok(None)`. Stop on `Err`. Send
//! each packet from [`Session::pop_datagram`] until it returns `None`. For
//! each writable control connection, pull messages with [`Session::pop_reliable`].
//! Preserve their order and boundaries. Never wait for one connection to
//! drain before servicing the others.
//!
//! After applying a batch, the game can commit effects for inputs before
//! [`Session::confirmed_until`]. Even a call that returned no batch can
//! confirm an earlier prediction. Keep snapshots from that boundary onward for
//! corrections and deliberate replays.
//!
//! Once the simulation has used actual inputs through a snapshot, the session
//! can compare that snapshot's checksum with another client's. Deliberate
//! replay holds back `confirmed_until()` so the game keeps enough history,
//! but does not delay checksum comparisons. A disagreement during replay or
//! between clients produces an [`Event::Desync`]. The game can keep running.
//!
//! # Leaving a game
//!
//! A guest calls [`Session::leave`]. The authority can call [`Session::kick`]
//! instead. Keep driving the session in both cases. The authority attaches
//! each decision to a fresh tick of its own inputs. For example, a decision
//! on tick 40 keeps the guest's inputs through tick 41. On tick 42 the game
//! applies [`MembershipChange::Left`] before simulating the remaining inputs.
//! Retries carry the same decision. A planned departure needs no pause.
//!
//! Do not close a route just because a player left the simulation. A
//! slower machine may still need that guest's last input. The authority
//! waits for everyone to report receipt before sending permission to close.
//! An [`Event::Released`] naming **your own** ID means you can stop playing
//! and close your connections. The authority must keep sending reliable
//! messages even after its local release event. Let the guest close its end
//! after reading the permission. Process complete messages before reporting
//! the end of a connection, even when both happen in the same network poll.
//!
//! Calling `leave` on the authority ends the whole game. After receiving
//! [`Event::SessionEnded`], stop advancing. On the authority, drain the
//! reliable queues and finish any partial writes before closing connections.
//!
//! # Losing a connection
//!
//! A silent gameplay route does not by itself remove a player. The game can
//! repair the route or have the authority close a guest's connection. Call
//! [`Session::connection_lost`] when a reliable connection closes. If the
//! authority is gone, guests cannot continue. Otherwise each survivor finishes
//! outstanding work and reports how far it simulated with actual inputs,
//! including ticks it may deliberately replay. Keep calling
//! [`Session::advance_tick`] during recovery so it can send that report.
//!
//! Suppose B simulated C's actual shot on tick 4, but A missed the shot before
//! C disconnected. The authority arranges for A to receive C's actual input
//! before the game resumes. Both survivors keep the shot. A can correct its
//! prediction, but neither machine needs to undo any confirmed effects.
//!
//! If a scheduled guest disappears early, recovery keeps the inputs needed
//! for the longest such prefix among the survivors, but never asks for inputs
//! beyond the planned departure. If that prefix ends at snapshot 37 and
//! the guest was going to leave at 42, it now leaves at 37. A late copy of the
//! original instruction does not remove it a second time.
//!
//! # Checking the simulation
//!
//! Guests report checksums for snapshots based on actual inputs. The authority compares every pair
//! of reports for a snapshot, even if it has not reached that tick itself.
//! [`Event::Desync`] identifies two different results, not which one was wrong.
//! Each guest keeps the latest 128 unsent reports. The authority keeps results
//! for the latest 128 reported snapshots. A slow connection can therefore
//! miss a comparison, but cannot delay gameplay. Local [`SyncTest`] replay
//! checks are independent of those queues.
//!
//! # Handling errors
//!
//! Submit only the requested checksums, once per snapshot in the batch. An
//! unexpected submission panics. If a checksum is missing, submit it and try again. A [`SessionFailure`]
//! ends the game. Stop servicing the failed session and close its routes.
//!
//! The `box_game` example runs two or three clients over loopback UDP and TCP.
//! See the [comparison guide](https://github.com/caspark/ggrsx/blob/main/COMPARISON.md)
//! if you are moving an existing game to this library.
#![forbid(unsafe_code)]

mod error;
mod peer;
mod session;
mod wire;

pub use error::{
    AdvanceError, InvalidInputDelay, KickError, SessionCreationError, SessionFailure, TickExhausted,
};
pub use peer::NetworkStats;
pub use session::Session;

use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::{
    num::{NonZeroU16, NonZeroU32},
    time::Duration,
};

/// The application gives each machine a distinct ID. All machines must use
/// the same IDs because the simulation receives inputs in that order.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct ClientId(pub u64);

/// Snapshot 5 is the game state just before input 5. Running that input
/// produces snapshot 6. Subtracting two ticks gives a signed difference.
#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
pub struct Tick(pub u32);

impl Tick {
    /// The game starts at this snapshot before applying any inputs.
    pub const ZERO: Self = Self(0);

    // Clamp history and look-ahead windows only. Simulation advancement must fail
    // on exhaustion rather than returning the same tick twice.
    fn history_start(self, count: u32) -> Self {
        Self(self.0.saturating_sub(count))
    }

    fn window_end(self, count: u32) -> Self {
        Self(self.0.saturating_add(count))
    }

    /// Move back by `offset` ticks, or return `None` before the initial snapshot.
    pub fn checked_sub(self, offset: u32) -> Option<Self> {
        self.0.checked_sub(offset).map(Self)
    }

    /// Iterate from this tick up to but excluding `end`. A reversed range is empty.
    pub fn ticks_until(
        self,
        end: Self,
    ) -> impl DoubleEndedIterator<Item = Self> + ExactSizeIterator {
        (self.0..end.0).map(Self)
    }

    /// Return `TickExhausted` instead of wrapping past `u32::MAX`.
    pub fn checked_add(self, offset: u32) -> Result<Self, TickExhausted> {
        self.0.checked_add(offset).map(Self).ok_or(TickExhausted)
    }
}

impl std::fmt::Display for Tick {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

impl std::ops::Sub for Tick {
    type Output = i64;

    fn sub(self, rhs: Self) -> i64 {
        i64::from(self.0) - i64::from(rhs.0)
    }
}

/// Implement this for the controls one machine supplies for one tick. Each
/// method must give the same result for the same inputs. If a real input
/// equals a prediction, the game will not replay that tick, so equal values
/// must have identical effects. Sending and receiving an input must preserve
/// those effects too.
///
/// Limit the size of every collection when deserializing, including nested
/// fields. Even a small packet can tell a deserializer to allocate a large
/// collection.
pub trait Input: Clone + Default + PartialEq + Serialize + DeserializeOwned {
    /// Predict missing controls from the last real input. The session repeats
    /// this prediction until more inputs arrive. Before the first real input
    /// it uses `Default` instead.
    fn predict(&self) -> Self;

    /// Fill the gap when the sender increases its delay. For example, with a
    /// delay of 2, the sample taken at tick 10 goes to tick 12. If the delay
    /// rises to 4, the next sample goes to tick 15. The sender calls `pad` on
    /// the input for tick 12 and sends the result for ticks 13 and 14.
    ///
    /// A game might keep a held direction but clear a fire command. Every
    /// peer plays these inputs, even with prediction disabled. Before the
    /// first sample the session fills any gap with `Default`.
    fn pad(&self) -> Self;

    /// May the session discard this fresh sample to reduce delay by one tick?
    /// `previous` is the last input it assigned. Even two identical commands
    /// might need separate ticks, for example if each one fires a shot.
    fn can_skip(&self, previous: &Self) -> bool;
}

/// A game can deliberately replay recent ticks to exercise rollback, even
/// offline or when no prediction needs correcting.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum SyncTest {
    #[default]
    Disabled,
    /// Replay up to `distance` earlier ticks on each advance. With `verify`
    /// enabled, the session compares the new checksums with the previous ones
    /// until the first input that changed. A correction can legitimately
    /// change every subsequent result.
    Replay { distance: NonZeroU16, verify: bool },
}

impl SyncTest {
    fn distance(self) -> u32 {
        match self {
            Self::Disabled => 0,
            Self::Replay { distance, .. } => u32::from(distance.get()),
        }
    }

    /// This returns true when the session checks its own replay results.
    pub fn verifies(self) -> bool {
        matches!(self, Self::Replay { verify: true, .. })
    }
}

/// These settings control how far the game can predict and how the machines
/// exchange inputs. Each sender uses Postcard to serialize inputs and compresses
/// the differences between consecutive ticks. With each fresh sample or retry,
/// it sends every input the recipient has yet to acknowledge, up to 128 ticks.
/// Large inputs can therefore cost much more bandwidth when packets get lost.
/// A packet can expand to at most 8 MiB before the game deserializes the inputs.
///
/// Choose a target of at least 64 bytes and a maximum between that target and
/// 65,535 bytes. For example, if your transport allows 1,200 bytes and you add
/// a 20-byte header, set both limits to at most 1,180. Each input must fit in
/// one packet even on a retry, when acknowledging the other peer’s inputs can
/// take up to five bytes. On the authority, a departure can add up to eleven
/// bytes to that header. Each compressed record must also fit in 65,509
/// bytes so the authority can forward it during recovery.
#[derive(Clone, Copy, Debug)]
pub struct Options {
    /// The game can predict 0 to 127 ticks ahead. Zero selects lockstep, where
    /// every tick waits for real inputs.
    pub max_prediction: u32,
    /// The game can replay recent ticks even when its predictions were right.
    pub sync_test: SyncTest,
    /// Peers compare snapshots based on actual inputs at this interval, or skip
    /// comparisons for `None`.
    pub checksum_interval: Option<NonZeroU32>,
    /// The sender aims for this packet size or smaller, but a single large input
    /// can exceed it.
    pub target_bytes: usize,
    /// This limit includes the library’s headers. Subtract any headers your
    /// application adds from the transport limit.
    pub max_bytes: usize,
    /// Report a degraded gameplay link after this much silence. Allow more than 500 ms.
    pub disconnect_timeout: Duration,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            max_prediction: 8,
            sync_test: SyncTest::Disabled,
            checksum_interval: None,
            target_bytes: 1200,
            max_bytes: 65507,
            disconnect_timeout: Duration::from_secs(5),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MembershipChange {
    /// This is the first tick for which this client supplies no input.
    Left(ClientId),
}

#[derive(Clone, Debug, PartialEq)]
pub struct ClientInput<I> {
    pub client: ClientId,
    pub input: I,
}

#[derive(Clone, Debug, PartialEq)]
pub struct TickInputs<I> {
    /// Each active client contributes one input, in ascending ID order.
    pub clients: Vec<ClientInput<I>>,
    /// Apply these changes before the inputs, including when replaying a tick.
    pub membership_changes: Vec<MembershipChange>,
}

/// Run one tick using these inputs. `snapshot_tick` identifies the state
/// after the tick, so the first step of a new game produces snapshot 1.
#[derive(Debug)]
pub struct SimulationStep<I> {
    pub snapshot_tick: Tick,
    pub inputs: TickInputs<I>,
    /// If this is true, submit the resulting checksum under `snapshot_tick`
    /// before asking the session for more work.
    pub needs_checksum: bool,
}

/// Restore snapshot `start` once and execute every step in order. Replace
/// the affected snapshots with the new results. A simulation worker can run
/// the whole batch without consulting the session.
#[derive(Debug)]
pub struct SimulationBatch<I> {
    pub start: Tick,
    pub steps: Vec<SimulationStep<I>>,
}

/// Send these bytes together to the named client. A relay may add its own
/// header, but it must deliver the original bytes to the receiving session.
#[derive(Debug)]
pub struct Datagram {
    pub destination: ClientId,
    pub bytes: Vec<u8>,
}

/// Why the authority scheduled a departure.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Departure {
    /// The client asked to leave.
    Left,
    /// The authority removed the client.
    Kicked,
}

/// Use these notices to update the display or close network connections. The
/// simulation should use [`TickInputs::membership_changes`] instead, so it
/// removes a departing client at the same tick every time it runs.
#[derive(Debug)]
pub enum Event {
    /// The peer has been silent for half the allowed time. `deadline` is
    /// when the session reports a degraded route if no valid packet arrives.
    Interrupted {
        client: ClientId,
        deadline: Duration,
    },
    /// We heard from this peer again after an interruption.
    Resumed(ClientId),
    /// The session no longer exchanges packets with this peer. The game
    /// may still have inputs to play from before the departure.
    Disconnected(ClientId),
    /// Everyone who needs the departing client's controls has them. If this
    /// is your ID, close your routes and stop. The authority must still send
    /// queued reliable messages and let the departing guest close its link.
    Released { client: ClientId, reason: Departure },
    /// The authority ended the game. Flush its reliable messages before closing.
    SessionEnded,
    /// A machine reports that one of its gameplay routes stopped or resumed working.
    LinkChanged {
        reporter: ClientId,
        peer: ClientId,
        degraded: bool,
    },
    /// Two checksums disagree. If both client IDs match, the first value
    /// came from the original execution and the second from a local replay.
    /// The application decides whether to stop the game.
    Desync {
        tick: Tick,
        first: (ClientId, u128),
        second: (ClientId, u128),
    },
}
