//! ggrsx lets a game simulate a tick before every player's controls arrive.
//! If the real controls differ from a prediction, the game restores a saved
//! state and runs the affected ticks again. This is called rollback.
//!
//! Each machine supplies one [`Input`] per tick for everyone playing on it.
//! Agree on the authority, client IDs, starting state, tick rate, input format,
//! protocol version, packet limits and checksum interval before play. Each
//! machine can choose its own input delay, prediction limit and replay settings.
//!
//! # Running a game
//!
//! Start with [`Rollback::online`] or [`Rollback::offline`]. Save snapshot
//! zero, the state before input zero. Reserve [`Rollback::required_snapshot_count`]
//! snapshots including the current one. You can run the two loops below on
//! separate threads or alternate between them in a single game loop.
//!
//! ## Simulation
//!
//! 1. When a tick is due, pass all pending [`NetworkUpdate`]s in order to
//!    [`Rollback::advance_tick`]. Offline, pass `[]`. Consume button presses
//!    only inside the sampling closure. A retry may not call it.
//! 2. Send any [`Advance::assignments`] to [`Network::apply`] immediately,
//!    even if the attempt produced no simulation work.
//! 3. For each batch, restore its starting snapshot once. Run every step in
//!    order, save the resulting snapshot and [`submit_checksum`](Rollback::submit_checksum)
//!    when requested. A local verification replay may return a [`Desync`].
//! 4. Online, send any [`Rollback::take_progress`] result to [`Network::apply`]
//!    on the same ordered queue as assignments. Do this after every attempt.
//! 5. Publish the completed world. Commit effects and discard snapshots before
//!    [`Rollback::confirmed_until`]. Check it even when no batch was issued.
//!    Advance the game clock only if [`Rollback::next_tick`] increased.
//!
//! ## Networking
//!
//! Each guest needs datagrams and one ordered, reliable connection to the
//! authority. Authenticate the machine that sent each packet and reject other
//! games' traffic. Pass that sender, not a client named inside the packet, to
//! [`Network::receive_datagram`]. The authority distributes everyone's inputs.
//!
//! If two guests also have an authenticated path to each other, either can
//! call [`Network::set_shortcut`] to send extra copies of its own inputs. A
//! copy that arrives first is **real**: it can confirm play and survive the
//! sender's departure. Guests need no reliable link to each other. Losing a
//! shortcut never requires a change to gameplay or admission.
//! [`NetworkStats::round_trip`] still measures timing through the authority.
//! Enable shortcuts at both ends for [`NetworkStats::shortcut_round_trip`].
//! A one-way shortcut can still contribute [`NetworkStats::shortcut_inputs`].
//!
//! Deliver incoming messages with [`Network::receive_reliable`] and
//! [`Network::receive_datagram`]. Service [`Network::next_timeout`] with
//! [`Network::handle_timeout`] using the same local clock as for arrivals.
//! Wake promptly on local submissions. Keep going during stalls and replays.
//!
//! After processing work, drain [`Network::pop_event`] until `Ok(None)`.
//! Stop on failure. Move all [`Network::drain_updates`] results to simulation
//! in order. Send outgoing datagrams with [`Network::pop_datagram`]. Pull
//! messages with [`Network::pop_reliable`] only when that connection can
//! accept a whole message. Preserve order and boundaries. Never wait for
//! one connection to drain before servicing the others. Bound the application's
//! work queues and service them promptly. If an ordered handoff cannot be
//! delivered, stop instead of dropping a fact.
//!
//! # Joining a running game
//!
//! Set [`Options::joining`] on all machines before play, even for a solo
//! authority. Agree on finite [`JoinLimits`]. Leave joining disabled if you
//! don't want to keep history. A joining machine uses the same application
//! ID on return, but starts from a new snapshot on a fresh connection.
//!
//! 1. Authenticate the connection. On the authority, call [`Network::prepare`]
//!    with the new ID and an [`Admission`] policy. Pin the returned confirmed
//!    snapshot separately from the rollback ring. Send the complete world,
//!    including its tick and game version, over your own channel. If you
//!    cannot supply it, call [`Network::cancel`]. Each offer is independent.
//! 2. On the newcomer, start [`Network::join`]. Keep servicing both loops'
//!    network calls on **all** machines, including `pop_reliable` for each
//!    writable link. The authority uses these calls to drive admission. Allow
//!    65,535 bytes per reliable message, plus your framing. Interleave bounded
//!    chunks of world data with control traffic; don't queue an entire snapshot
//!    ahead of a departure. [`Network::routes`] lists logical participants,
//!    not required sockets. Service the authority path during preparation,
//!    before there are timing stats.
//! 3. Verify the snapshot's integrity and tick against [`Network::snapshot_tick`].
//!    Restore that world before calling [`Network::start_replay`] once. Save
//!    this snapshot as the first in the rollback ring. Use the returned
//!    [`Rollback`] for catch-up **and** play. Set the requested input delay.
//! 4. While [`Rollback::catching_up`], run extra ordinary attempts with a
//!    work limit, yielding to networking and presentation. Stop the burst on
//!    a stall or when catch-up ends. The closure first runs at the local join
//!    tick, even on a stall. Preserve absolute ticks and checksums. Suppress
//!    user-visible effects of every input before [`Rollback::local_start`],
//!    including if a later correction replays them.
//!
//! The authority streams confirmed history while the snapshot travels. It
//! chooses a confirmed boundary near live play. As replay catches up to that
//! boundary, the learner must acknowledge fresh datagrams from the authority
//! for every started stream. The authority also checks each incumbent link.
//! An announced stream with no records yet can qualify by echoing a challenge
//! before its first assignment. No incumbent needs a route to the learner.
//! Only the authority supplies inputs during preparation. Once the authority
//! commits, a guest that knows the decision can send a direct copy even if
//! the newcomer hasn't heard the decision yet. The newcomer keeps such
//! inputs private until its notice or announcement arrives. A change in
//! membership or excessive replay lag can replace the boundary
//! without repeating the snapshot. Admission needs a stable roster for long
//! enough, timely control and datagram service, sufficient retained history,
//! a learner faster than the game, and an available announcement slot.
//! A learner that cannot keep up may never qualify. The application can
//! impose a timeout and cancel or close that connection.
//!
//! Commitment makes the newcomer responsible for recovery immediately. An
//! authority **input** announces participation. For example, with lead 12
//! and prefix 3, an announcement at 100 joins the client at 112 and supplies
//! actual defaults for ticks 112–114. With delay 3 its first sample at 112
//! supplies tick 115. A lost connection can leave just those defaults, or
//! with zero prefix no interval at all. If queued authority assignments have
//! already missed the slot, the newcomer departs without joining. Apply
//! [`MembershipChange::Joined`] and [`MembershipChange::Left`] before that
//! tick's controls on every execution. Never infer membership from routes.
//!
//! A [`Route::Preparing`] offer can disappear without a disconnection event.
//! Release pins and setup work when an offer ends. Drain terminal messages
//! even after routing ends. Bind callbacks, queued bytes and snapshot work
//! to the particular authenticated connection. Retire or discard them before
//! reusing an ID: a delayed EOF must never close the replacement. The library
//! rejects stale gameplay packets within the game; the transport must still
//! reject traffic from other games and authenticate each packet's sender.
//!
//! # Leaving a game
//!
//! A guest can [`leave`](Network::leave) or the authority can [`kick`](Network::kick)
//! it. Stop play on the departing machine. Give the transport a chance to
//! drain reliable notices before closing. Deliver complete messages before
//! reporting EOF with [`Network::connection_lost`]. Losing the authority or
//! having it leave ends the game. Silence on a gameplay route alone does not
//! remove anyone. The application decides when to warn or close a link.
//!
//! On [`Event::Disconnected`] stop routing gameplay for that client. The
//! authority collects any inputs it missed from the remaining guests and
//! forwards the missing records. For example, if one survivor accepted a shot
//! at tick 40, all survivors keep that shot, even if nobody has simulated it
//! yet. With no more inputs from that client, [`MembershipChange::Left`]
//! applies before input 41, including on replay. Other streams stay live.
//!
//! When a guest leaves voluntarily and the authority has every input the
//! guest assigned to its network, the authority can publish [`Update::Left`]
//! immediately. Guests with the same inputs can do so as soon as they hear
//! from the authority. Keep servicing reliable links: other survivors may
//! still need repairs before they can apply the departure.
//!
//! # Results and failures
//!
//! Guests report checksums of snapshots based on actual inputs. Deliberate
//! replay holds back effects but does not delay these comparisons. Guests
//! retain the latest 128 unsent reports. The authority compares results as
//! they arrive and keeps the latest 128 per participating machine. A slow
//! connection can miss a comparison without delaying gameplay. The game
//! decides whether a disagreement should stop play.
//!
//! Submit a requested checksum exactly once. An unexpected submission panics.
//! If one is missing, submit it and retry. A [`SessionFailure`] ends play:
//! stop both loops, close the routes and ignore late worker results. When
//! running on separate threads, check for termination before publishing a
//! world. `Rollback` and `Network` report failures independently.
//!
//! The `box_game` example uses loopback UDP and TCP.
#![forbid(unsafe_code)]

mod admission;
mod archive;
mod control;
mod error;
mod network;
mod peer;
mod rollback;
mod wire;

pub use admission::{Admission, JoinLimits, PrepareError, Route};
pub use error::{
    AdvanceError, InvalidInputDelay, KickError, SessionCreationError, SessionFailure, TickExhausted,
};
pub use network::{Network, NetworkUpdate, Update};
pub use peer::NetworkStats;
pub use rollback::{Advance, LocalUpdate, Rollback};

use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::num::{NonZeroU16, NonZeroU32};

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
/// collection. Budget for many ticks in memory: a slow machine can receive
/// up to 255 ticks beyond its assigned inputs, and replay history can be
/// longer still. A learner can also hold 128 unexecuted history ticks, up
/// to 765 live ticks per source before it knows its start, and the final
/// records of retired sources covered by the archive. Enforce bounds on
/// decoded inputs appropriate to your roster and device.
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
/// the differences between consecutive ticks. During play, each link with
/// the authority can retry up to 510 unacknowledged inputs per stream.
/// Large inputs can cost much more bandwidth when packets get lost.
/// Shortcuts add traffic even without loss but never require retries.
///
/// One packet can carry up to 128 records across several input streams.
/// Together they can expand to at most 8 MiB before deserialization.
/// For each remote stream, the receiver can hold up to 128 out-of-order
/// runs of inputs. Guests keep up to 510 recent compressed records per
/// stream for departure repairs. The authority keeps up to 765 per stream
/// so it can also forward inputs to learners. These buffers grow on demand.
///
/// Choose a target of at least 64 bytes and a maximum between that target and
/// 65,535 bytes. For example, if your transport allows 1,200 bytes and you add
/// a 20-byte header, set both limits to at most 1,180. Each framed input must
/// fit in one packet with up to 33 bytes of headers. With joining enabled,
/// allow up to 38 bytes of headers instead, plus 23 bytes in the record for
/// an announcement. The complete record must also fit in 65,509 bytes so
/// the authority can forward it during recovery.
#[derive(Clone, Copy, Debug)]
pub struct Options {
    /// Set this on every online machine, including newcomers, to support admission.
    pub joining: Option<JoinLimits>,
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
}

impl Options {
    fn validate(self) -> Result<(), SessionCreationError> {
        if self.max_prediction > 127 {
            return Err(SessionCreationError::PredictionWindowTooLarge(
                self.max_prediction,
            ));
        }
        if self.target_bytes < 64 || self.target_bytes > self.max_bytes || self.max_bytes > 65535 {
            return Err(SessionCreationError::InvalidPacketLimits {
                target_bytes: self.target_bytes,
                max_bytes: self.max_bytes,
            });
        }
        Ok(())
    }
}

impl Default for Options {
    fn default() -> Self {
        Self {
            joining: None,
            max_prediction: 8,
            sync_test: SyncTest::Disabled,
            checksum_interval: None,
            target_bytes: 1200,
            max_bytes: 65507,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MembershipChange {
    /// Add this client before applying its first input.
    Joined(ClientId),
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

/// Send these bytes together, unchanged, to this physical destination. A
/// packet from the authority may contain inputs from several participants.
#[derive(Debug)]
pub struct Datagram {
    pub destination: ClientId,
    pub bytes: Vec<u8>,
}

/// Why the authority closed a gameplay route.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Departure {
    /// The client asked to leave.
    Left,
    /// The authority removed the client.
    Kicked,
    /// The reliable connection closed unexpectedly.
    Lost,
}

/// Two different results for one snapshot. Matching IDs mean a local replay
/// differed from the original execution. Neither result is necessarily correct.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Desync {
    pub tick: Tick,
    pub first: (ClientId, u128),
    pub second: (ClientId, u128),
}

/// Connection notices and peer comparisons. Apply membership changes only
/// through [`TickInputs::membership_changes`], including on replay.
#[derive(Debug)]
pub enum Event {
    /// Stop routing gameplay. The authority should still send any queued
    /// kick notice before closing the control connection.
    Disconnected { client: ClientId, reason: Departure },
    /// The authority cancelled this machine's preparation. Discard the import.
    Cancelled,
    /// The authority removed this machine. Stop local play.
    Kicked,
    /// The authority ended the game. Drain its reliable notices before closing.
    SessionEnded,
    /// Two participating machines reported different results.
    Desync(Desync),
}

#[cfg(test)]
mod tests;
