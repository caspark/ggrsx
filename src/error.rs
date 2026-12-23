//! Failures are specific to the operation the application can retry or must stop.

use crate::{ClientId, Tick};
use std::{error::Error, fmt};

/// A session cannot start with invalid settings or an ambiguous roster.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SessionCreationError {
    PredictionWindowTooLarge(u32),
    ReplayDistanceTooLarge(u32),
    ZeroChecksumInterval,
    InvalidPacketLimits { target_bytes: usize, max_bytes: usize },
    DisconnectTimeoutTooShort(std::time::Duration),
    /// The ID occurs twice, possibly once as the local client.
    DuplicateClient(ClientId),
}

impl fmt::Display for SessionCreationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::PredictionWindowTooLarge(ticks) => write!(f, "max_prediction {ticks} exceeds 127 ticks"),
            Self::ReplayDistanceTooLarge(ticks) => write!(f, "sync_test_distance {ticks} exceeds 65535 ticks"),
            Self::ZeroChecksumInterval => f.write_str("checksum_interval must be positive or None"),
            Self::InvalidPacketLimits { target_bytes, max_bytes } => write!(f, "invalid packet target {target_bytes} and maximum {max_bytes}; expected 64 <= target_bytes <= max_bytes <= 65535"),
            Self::DisconnectTimeoutTooShort(timeout) => write!(f, "disconnect_timeout {timeout:?} must exceed 500 ms"),
            Self::DuplicateClient(id) => write!(f, "client {} occurs twice in the roster", id.0),
        }
    }
}

impl Error for SessionCreationError {}

/// The requested delay exceeds the input window. The previous target still applies.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InvalidInputDelay(pub u32);

impl fmt::Display for InvalidInputDelay {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "input delay {} is outside 0 to 127 ticks", self.0)
    }
}

impl Error for InvalidInputDelay {}

/// A local, unknown or already disconnected client cannot be disconnected.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NotActivePeer {
    pub client: ClientId,
}

impl fmt::Display for NotActivePeer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "client {} is not an active remote peer", self.client.0)
    }
}

impl Error for NotActivePeer {}

/// The resulting tick cannot be represented. Ticks never wrap.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TickExhausted;

impl fmt::Display for TickExhausted {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("tick exceeds u32::MAX; start a new session before advancing further")
    }
}

impl Error for TickExhausted {}

/// Rejected checksum submission. Only a replay mismatch stops the session.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChecksumError {
    /// No result is outstanding for this snapshot. Check which keys are still needed.
    UnexpectedChecksum(Tick),
    /// The same inputs produced a different snapshot. Stop the session.
    ReplayMismatch(Tick),
}

impl fmt::Display for ChecksumError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnexpectedChecksum(tick) => write!(f, "no checksum requested for snapshot {}", tick.0),
            Self::ReplayMismatch(tick) => write!(f, "replay changed snapshot {} despite identical inputs", tick.0),
        }
    }
}

impl Error for ChecksumError {}

/// Only `MissingChecksum` allows a retry. Stop the session for every other failure.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AdvanceError {
    /// Submit this outstanding snapshot before requesting another batch.
    MissingChecksum(Tick),
    /// The application did not drain events before the queue filled.
    EventOverflow,
    /// An earlier checksum submission found a nondeterministic replay.
    ReplayMismatch(Tick),
    /// A correction needs an input outside the retained or revisable prefix.
    HistoryUnavailable(Tick),
    /// A delayed input or simulation result needs a tick beyond `u32::MAX`.
    TickExhausted,
    /// A fresh sample or its padding could not be serialized.
    InvalidInput,
    /// A single input exceeds the decoded limit or cannot fit in a datagram.
    InputTooLarge,
}

impl fmt::Display for AdvanceError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MissingChecksum(tick) => write!(f, "submit the checksum for snapshot {} before advancing", tick.0),
            Self::EventOverflow => f.write_str("session event queue overflowed; drain events after each drive cycle"),
            Self::ReplayMismatch(tick) => ChecksumError::ReplayMismatch(*tick).fmt(f),
            Self::HistoryUnavailable(tick) => write!(f, "cannot revise input {} outside rollback history", tick.0),
            Self::TickExhausted => TickExhausted.fmt(f),
            Self::InvalidInput => f.write_str("cannot serialize local input or padding with Postcard"),
            Self::InputTooLarge => f.write_str("reduce local input size to fit the 8 MiB expansion limit and configured datagram size"),
        }
    }
}

impl Error for AdvanceError {}
