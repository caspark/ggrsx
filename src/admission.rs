//! Ownership of a route ends on disconnect. Its simulation interval and the
//! records needed to reconstruct it can outlive the connection.

use crate::{ClientId, Tick};
use serde::{Deserialize, Serialize};

/// Enable joining on every machine. Agree on these bounds before play.
/// The authority alone keeps the archive. A larger archive allows slower
/// snapshot transfers; it does not enlarge the ordinary rollback window.
#[derive(Debug, Clone, Copy)]
pub struct JoinLimits {
    /// Count the authority, connected guests and concurrent preparations.
    /// A departed guest's final inputs can still overlap a new guest's first
    /// inputs. If the game has a hard player limit, reserve those places too.
    pub clients: usize,
    /// History length, including assigned inputs ahead of confirmation.
    pub ticks: u32,
    /// Budget for retained encoded inputs, decoder bases, roster and checksums.
    /// This counts payload and protocol metadata, not allocator overhead.
    pub bytes: usize,
}

/// Admission policy supplied by the authority, in simulation ticks.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct Admission {
    /// Wait this many ticks from the announcement to first participation.
    pub lead: u8,
    /// Guarantee this many initial defaults (0..=127). Usually equal to the
    /// newcomer's input delay. `lead + prefix` must not exceed 255.
    pub prefix: u8,
    /// Maximum gap between the completed tips reported to the authority's
    /// network at commitment. Allow time for path checks and replay, but
    /// leave enough lead for the newcomer to catch up before its first input.
    pub max_lag: u32,
}

impl Admission {
    pub(crate) fn span(self) -> u32 {
        u32::from(self.lead) + u32::from(self.prefix)
    }

    pub(crate) fn valid(self) -> bool {
        self.prefix <= 127 && self.span() <= 255
    }
}

/// Current routing work. Poll this view instead of queuing connect and
/// disconnect callbacks for every revision of a tentative roster.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Route {
    /// The authority and learner are preparing the transfer. They need both
    /// channels. Other guests need not set up any routes to the learner.
    Preparing,
    /// The client participates in recovery. We have not yet observed a
    /// timing exchange at or after its entry tick.
    Committed,
    /// A starting participant, or a newcomer observed at live pace.
    Playing,
}

/// Refusing an offer does not interrupt play.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PrepareError {
    Unavailable,
    InvalidTiming,
    InUse,
    Capacity,
    HistoryUnavailable,
}

impl std::fmt::Display for PrepareError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Unavailable => "joining requires a running authority with an archive",
            Self::InvalidTiming => "prefix must be at most 127 and total lead at most 255",
            Self::InUse => "retire the previous connection before reusing this ID",
            Self::Capacity => "no admission slot available",
            Self::HistoryUnavailable => "the confirmed snapshot lacks a complete decoding basis",
        })
    }
}

impl std::error::Error for PrepareError {}

/// Only the stable ID leaves the library. The serial distinguishes old
/// intervals, in-flight repairs and the two directions of a reused link.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub(crate) struct Key {
    pub id: ClientId,
    pub serial: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Marker {
    pub key: Key,
    pub lead: u8,
    pub prefix: u8,
}

impl Marker {
    pub fn period(self, tick: Tick) -> Option<Period> {
        if self.key.serial == 0 || self.prefix > 127 || self.lead.checked_add(self.prefix).is_none()
        {
            return None;
        }
        let join = tick.checked_add(self.lead.into()).ok()?;
        Some(Period {
            key: self.key,
            announced: Some(tick),
            join,
            first: join.checked_add(self.prefix.into()).ok()?,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Period {
    pub key: Key,
    /// Initial clients have no announcement and no Joined event.
    pub announced: Option<Tick>,
    pub join: Tick,
    /// First transmitted record. Earlier participating ticks use Default.
    pub first: Tick,
}

impl Period {
    pub fn valid(self) -> bool {
        self.key.serial != 0
            && match self.announced {
                None => self == Self::initial(self.key),
                Some(tick) => {
                    tick <= self.join
                        && (0..=127).contains(&(self.first - self.join))
                        && self.first - tick <= 255
                }
            }
    }

    pub fn initial(key: Key) -> Self {
        Self {
            key,
            announced: None,
            join: Tick::ZERO,
            first: Tick::ZERO,
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct Slot {
    pub marker: Marker,
    pub latest: Tick,
}
