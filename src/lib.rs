//! Rollback for a preconnected mesh. A relay is fine: provide the authenticated
//! logical sender of each datagram and reject traffic from other sessions.
//! There is no handshake. Agree on IDs, input format, initial state, tick rate,
//! protocol version and packet limits before play. Match intervals to compare
//! checksums. Delay, replay distance and prediction limits are local policies.
//!
//! # Drive loop
//!
//! 1. Create a [`Session`] and save snapshot zero. Keep `required_snapshot_count()`
//!    snapshots, including the current one.
//! 2. Call `receive` for arrivals and `handle_timeout` at `next_timeout`, using
//!    one local monotonic origin. Drain `pop_event` and `pop_outgoing` until empty.
//!    Keep servicing the network while stalled or executing a batch.
//! 3. When due, call `advance_tick` with a closure that consumes fresh controls.
//!    Drain new output immediately. No batch means wait for input or a deadline.
//! 4. Restore the batch's starting snapshot, apply each tick in order, and save
//!    the result. Submit requested checksums by resulting snapshot before the
//!    next advance. Only work past the previous tip moves the simulation clock.
//! 5. Commit effects for inputs strictly before `confirmed_until` only after
//!    executing the corresponding batch. A retry can confirm unchanged inputs
//!    without a batch. Do not release the same effect twice on replay. Retain
//!    snapshots from [`Session::earliest_replay_tick`] through the tip.
//!
//! # Failure handling
//!
//! Correct invalid settings, delays and peer IDs at the call site. A missing
//! checksum leaves the next sample untouched: supply the outstanding snapshot
//! and retry. Stop on a replay mismatch or any other [`AdvanceError`].
//!
//! The application owns routing, clock, world and presentation. See the
//! `box_game` example. Peer checksums are best-effort diagnostics. Disconnect
//! reports are distributed, not consensus: unequal delivery can end the session
//! if peers disagree about already confirmed history.
#![forbid(unsafe_code)]

mod error;
mod peer;
mod session;
mod wire;

pub use error::{AdvanceError, ChecksumError, InvalidInputDelay, NotActivePeer, SessionCreationError, SessionFailure, TickExhausted};
pub use peer::NetworkStats;
pub use session::Session;

use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::{num::{NonZeroU16, NonZeroU32}, time::Duration};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct ClientId(pub u64);

/// Snapshot N precedes input N. Boundaries are exclusive, including confirmation.
#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
pub struct Tick(pub u32);

impl Tick {
    /// Initial snapshot, before any input has been applied.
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
    pub fn ticks_until(self, end: Self) -> impl DoubleEndedIterator<Item = Self> + ExactSizeIterator {
        (self.0..end.0).map(Self)
    }

    /// Return `TickExhausted` instead of wrapping past `u32::MAX`.
    pub fn checked_add(self, offset: u32) -> Result<Self, TickExhausted> {
        self.0
            .checked_add(offset)
            .map(Self)
            .ok_or(TickExhausted)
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

/// One client's input per tick. Methods must be deterministic. Equality must
/// mean identical simulation behavior: equal predictions are not rolled back.
/// Serialization must round-trip without changing these semantics.
/// Bound all collections in your deserializer,
/// including nested fields. A packet byte limit cannot bound allocations made by serde.
pub trait Input: Clone + Default + PartialEq + Serialize + DeserializeOwned {
    /// Speculate once from the last actual input and repeat until a correction.
    fn predict(&self) -> Self;

    /// Increasing delay creates a gap in the authoritative input stream.
    /// With delay 2, sample 10 occupies tick 12. At delay 4, sample 11 goes to
    /// tick 15. Fill ticks 13 and 14 with copies of `sample_10.pad()`: keep
    /// held controls but clear one-shot commands. All peers play these inputs,
    /// even when prediction is disabled. Initial padding uses `Default`.
    fn pad(&self) -> Self;

    /// Can we discard this fresh sample to reduce delay by one? `previous` is
    /// the last buffered input. Even identical commands may need separate ticks.
    fn can_skip(&self, previous: &Self) -> bool;
}

/// Forced replay is independent of ordinary prediction and peer checksums.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum SyncTest {
    #[default]
    Disabled,
    /// Restore up to `distance` previous ticks on each advance. Set `verify`
    /// to compare checksums when replaying the same input prefix.
    Replay { distance: NonZeroU16, verify: bool },
}

impl SyncTest {
    fn distance(self) -> u32 {
        match self {
            Self::Disabled => 0,
            Self::Replay { distance, .. } => u32::from(distance.get()),
        }
    }

    /// Whether forced replay requires checksums, even without peer comparison.
    pub fn verifies(self) -> bool {
        matches!(self, Self::Replay { verify: true, .. })
    }
}

/// Network records use Postcard, XOR against the preceding tick and per-tick
/// run-length encoding. Every fresh submission and periodic retry resends the
/// unacknowledged suffix (up to 128 records). Loss amplifies large inputs.
/// A packet expands to at most 8 MiB; bound application collections as well.
#[derive(Clone, Copy, Debug)]
pub struct Options {
    /// Maximum number of speculative ticks (0 to 127). Zero selects lockstep.
    pub max_prediction: u32,
    /// Optionally repeat earlier simulation work to exercise or verify rollback.
    pub sync_test: SyncTest,
    /// Compare confirmed snapshot checksums with peers at multiples of this interval.
    pub checksum_interval: Option<NonZeroU32>,
    /// Split between records at this soft limit (at least 64 bytes). One larger
    /// record travels alone; the library never fragments a record.
    pub target_bytes: usize,
    /// Hard limit including protocol framing. Must be between `target_bytes`
    /// and 65,535. Each record must fit with its length, starting tick and a
    /// five-byte ACK. Subtract application headers and respect transport limits.
    pub max_bytes: usize,
    /// Must exceed 500 ms so idle peers can exchange at least two probes.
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
    Left(ClientId),
}

#[derive(Clone, Debug, PartialEq)]
pub struct ClientInput<I> {
    pub client: ClientId,
    pub input: I,
}

#[derive(Clone, Debug, PartialEq)]
pub struct TickInputs<I> {
    /// Active clients in ascending ID order, after this tick's membership changes.
    pub clients: Vec<ClientInput<I>>,
    pub membership_changes: Vec<MembershipChange>,
}

/// One simulation tick. Apply membership changes before the inputs. The
/// snapshot and its optional checksum describe the result, not the starting state.
#[derive(Debug)]
pub struct SimulationStep<I> {
    pub snapshot_tick: Tick,
    pub inputs: TickInputs<I>,
    /// Submit the result under `snapshot_tick` before the next advance.
    pub needs_checksum: bool,
}

/// Restore snapshot `start` once and execute every step in order. Replace
/// speculative snapshots with the results. The batch contains everything a
/// simulation worker needs from the session, including the checksum schedule.
#[derive(Debug)]
pub struct SimulationBatch<I> {
    pub start: Tick,
    pub steps: Vec<SimulationStep<I>>,
}

#[derive(Debug)]
pub struct Datagram {
    pub destination: ClientId,
    pub bytes: Vec<u8>,
}

/// Asynchronous notifications. Update UI and routing, not simulation state:
/// use `TickInputs::membership_changes` for changes that recur on replay.
#[derive(Debug)]
pub enum Event {
    Interrupted {
        client: ClientId,
        deadline: Duration,
    },
    Resumed(ClientId),
    Disconnected(ClientId),
    /// Best effort. Repeated reports can produce duplicate notifications.
    Desync {
        client: ClientId,
        tick: Tick,
        local: u128,
        remote: u128,
    },
}
