//! Each operation describes what went wrong and whether the game can continue.

use crate::{ClientId, Tick};
use std::{error::Error, fmt};

/// A session cannot start with invalid settings or an ambiguous roster.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SessionCreationError {
    PredictionWindowTooLarge(u32),
    InvalidPacketLimits {
        target_bytes: usize,
        max_bytes: usize,
    },
    DisconnectTimeoutTooShort(std::time::Duration),
    /// The ID occurs twice, possibly once as the local client.
    DuplicateClient(ClientId),
    UnknownAuthority(ClientId),
}

impl fmt::Display for SessionCreationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::PredictionWindowTooLarge(ticks) => {
                write!(f, "max_prediction {ticks} exceeds 127 ticks")
            }
            Self::InvalidPacketLimits {
                target_bytes,
                max_bytes,
            } => write!(
                f,
                "packet target {target_bytes} and maximum {max_bytes} must both be between 64 and 65535 bytes, and the target cannot exceed the maximum"
            ),
            Self::DisconnectTimeoutTooShort(timeout) => {
                write!(f, "disconnect_timeout {timeout:?} must exceed 500 ms")
            }
            Self::UnknownAuthority(id) => write!(f, "authority {} is not in the roster", id.0),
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
        write!(f, "input delay {} exceeds the limit of 127 ticks", self.0)
    }
}

impl Error for InvalidInputDelay {}

/// Only the authority can schedule the removal of a connected guest.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KickError {
    NotAuthority,
    NotActiveGuest(ClientId),
    SessionFailed(SessionFailure),
}

impl fmt::Display for KickError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotAuthority => f.write_str("only the authority can remove a guest"),
            Self::NotActiveGuest(id) => write!(
                f,
                "client {} is not an active guest or is already leaving",
                id.0
            ),
            Self::SessionFailed(failure) => failure.fmt(f),
        }
    }
}

impl Error for KickError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::NotAuthority | Self::NotActiveGuest(_) => None,
            Self::SessionFailed(failure) => Some(failure),
        }
    }
}

/// The resulting tick cannot be represented. Ticks never wrap.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TickExhausted;

impl fmt::Display for TickExhausted {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("tick exceeds u32::MAX; start a new session before advancing further")
    }
}

impl Error for TickExhausted {}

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
            Self::MissingChecksum(tick) => write!(
                f,
                "submit the checksum for snapshot {tick} before advancing"
            ),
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

/// Once a session fails, it cannot issue more work or send datagrams.
/// Every event poll returns the original cause.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SessionFailure {
    /// The application did not drain events before the queue filled.
    EventOverflow,
    /// The reliable connection to the membership authority closed.
    AuthorityLost,
    /// This client sent an invalid message on the reliable connection.
    InvalidControl(ClientId),
    /// The survivors' reports cannot all be true. No single sender is known to be at fault.
    InconsistentRecovery,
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
            Self::AuthorityLost => f.write_str("lost the reliable connection to the membership authority"),
            Self::InvalidControl(id) => write!(f, "client {} sent an invalid control message", id.0),
            Self::InconsistentRecovery => f.write_str("the survivors disagree about which inputs are available for recovery"),
            Self::EventOverflow => f.write_str("the event queue filled up; drain events after processing each group of packets"),
            Self::HistoryUnavailable(tick) => write!(f, "the session cannot change input {tick} because it is already confirmed or no longer available"),
            Self::TickExhausted => TickExhausted.fmt(f),
            Self::InputSerializationFailed => f.write_str("Postcard could not serialize a local input or its padding"),
            Self::InputTooLarge => f.write_str("reduce the local input size to fit both the 8 MiB decoded limit and the configured datagram size"),
        }
    }
}

impl Error for SessionFailure {}
