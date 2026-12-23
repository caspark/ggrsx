//! Failures are specific to the operation the application can retry or must stop.

use crate::{ClientId, Tick};
use std::{error::Error, fmt};

/// A session cannot start with invalid settings or an ambiguous roster.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SessionCreationError {
    PredictionWindowTooLarge(u32),
    InvalidPacketLimits { target_bytes: usize, max_bytes: usize },
    DisconnectTimeoutTooShort(std::time::Duration),
    /// The ID occurs twice, possibly once as the local client.
    DuplicateClient(ClientId),
}

impl fmt::Display for SessionCreationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::PredictionWindowTooLarge(ticks) => write!(f, "max_prediction {ticks} exceeds 127 ticks"),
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

/// The application can correct an unexpected key. A failed session cannot
/// accept a result, even if a simulation worker was already computing it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChecksumError {
    UnexpectedChecksum(Tick),
    SessionFailed(SessionFailure),
}

impl fmt::Display for ChecksumError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnexpectedChecksum(tick) => write!(f, "no checksum was requested for snapshot {tick}"),
            Self::SessionFailed(failure) => failure.fmt(f),
        }
    }
}

impl Error for ChecksumError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::UnexpectedChecksum(_) => None,
            Self::SessionFailed(failure) => Some(failure),
        }
    }
}

/// If a checksum is missing, submit it and try again. The session has not
/// sampled another input. A terminal failure instead requires stopping play.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AdvanceError {
    MissingChecksum(Tick),
    SessionFailed(SessionFailure),
}

impl fmt::Display for AdvanceError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MissingChecksum(tick) => write!(f, "submit the checksum for snapshot {tick} before advancing"),
            Self::SessionFailed(failure) => failure.fmt(f),
        }
    }
}

impl Error for AdvanceError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::MissingChecksum(_) => None,
            Self::SessionFailed(failure) => Some(failure),
        }
    }
}

/// The first reason a session stopped. Once a session fails, it cannot issue
/// more work or send datagrams. Polling events keeps returning this reason.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SessionFailure {
    /// The application did not drain events before the queue filled.
    EventOverflow,
    /// Replaying the same inputs produced a different checksum for this snapshot.
    ReplayMismatch(Tick),
    /// The session cannot safely revise this input because it is already
    /// confirmed or no longer retained.
    HistoryUnavailable(Tick),
    /// A delayed input or simulation result needs a tick beyond `u32::MAX`.
    TickExhausted,
    /// Postcard could not serialize a local input or its padding.
    InputSerializationFailed,
    /// A single input exceeds the decoded limit or cannot fit in a datagram.
    InputTooLarge,
}

impl fmt::Display for SessionFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EventOverflow => f.write_str("the event queue filled up; drain events after processing each group of packets"),
            Self::ReplayMismatch(tick) => write!(f, "replaying the same inputs changed the checksum for snapshot {tick}"),
            Self::HistoryUnavailable(tick) => write!(f, "the session cannot change input {tick} because it is already confirmed or no longer available"),
            Self::TickExhausted => TickExhausted.fmt(f),
            Self::InputSerializationFailed => f.write_str("Postcard could not serialize a local input or its padding"),
            Self::InputTooLarge => f.write_str("reduce the local input size to fit both the 8 MiB decoded limit and the configured datagram size"),
        }
    }
}

impl Error for SessionFailure {}
