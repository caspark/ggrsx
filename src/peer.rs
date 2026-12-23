use crate::{
    Tick,
    wire::{self, WINDOW},
};
use std::{
    collections::{BTreeMap, VecDeque},
    time::Duration,
};

pub(super) const RESEND: Duration = Duration::from_millis(100);
pub(super) const PROBE: Duration = Duration::from_millis(250);

/// These measurements describe one remote machine from the local machine's
/// point of view. A relay, if any, is part of the measured path. Until the
/// first reply, `round_trip` is `None` and `tick_advantage` is zero.
/// We keep the lead as an `f64` because the midpoint of a round trip can
/// fall between ticks and smoothing introduces smaller fractions still.
#[derive(Clone, Copy, Debug, Default)]
pub struct NetworkStats {
    /// We smooth the time it takes a probe to reach the peer and come back.
    pub round_trip: Option<Duration>,
    /// We estimate our lead in ticks from probe round trips and smooth it over
    /// time. Negative values mean the peer is ahead.
    pub tick_advantage: f64,
    /// This counts local inputs the peer has yet to acknowledge, including those
    /// still waiting to be sent.
    pub unacked_inputs: u32,
}

/// Each remote machine has its own progress in both directions. For example,
/// the peer may have received our inputs through tick 9 even though we are
/// still waiting for its input for tick 7. We drop this state on departure;
/// the session keeps the inputs it needs to replay earlier ticks separately.
#[derive(Default)]
pub(super) struct Peer {
    /// The peer has acknowledged all our inputs before this tick.
    pub acked: Tick,
    /// We handed the transport all our inputs before this tick, even if it later
    /// dropped a packet.
    pub sent_until: Tick,
    /// The next send must include every input this peer still needs.
    pub pending_send: bool,
    /// `rx.until` is the first tick for which we still need this peer’s input.
    pub rx: wire::Receiver,
    /// When our clock reaches this deadline, we retry any unacknowledged inputs.
    pub retry: Duration,
    /// The next probe is due at this time even if the game has stalled.
    pub probe: Duration,
    /// Each unanswered probe records our send time and simulation tick so we can
    /// match the peer’s reply.
    pub probes: VecDeque<(Duration, Tick)>,
    /// We measure silence from the last valid packet or, before one arrives, from
    /// the first timer check.
    pub last_seen: Option<Duration>,
    /// We have warned the game about this peer’s silence and are waiting for a
    /// packet or a timeout.
    pub interrupted: bool,
    /// Probe replies update our timing estimates. We count outstanding inputs
    /// separately when the game asks.
    pub stats: NetworkStats,
    /// The peer’s checksums wait here until we confirm the corresponding snapshots
    /// and can compare results.
    pub checksums: BTreeMap<Tick, u128>,
}

impl Peer {
    /// If we sent at tick 10 and heard back at tick 13, we estimate we were
    /// at tick 11.5 when the peer answered. If it reported tick 12, our lead
    /// was -0.5 ticks. We use the first estimate directly, then move 15% of
    /// the way towards each new estimate without rounding to whole ticks.
    pub fn observe(
        &mut self,
        sent: Duration,
        now: Duration,
        start: Tick,
        remote: Tick,
        end: Tick,
        timeout: Duration,
    ) -> bool {
        let Some(rtt) = now.checked_sub(sent) else {
            return false;
        };
        let Some(index) = self.probes.iter().position(|&p| p == (sent, start)) else {
            return false;
        };
        if rtt > timeout || remote.0.abs_diff(end.0) > 2 * WINDOW {
            return false;
        }

        self.probes.drain(..=index);

        // Use simulation ticks because input delay can put a machine’s latest
        // assigned input several ticks ahead of the game it is actually running.
        let advantage =
            (i64::from(start.0) + i64::from(end.0) - 2 * i64::from(remote.0)) as f64 / 2.;
        if let Some(last) = self.stats.round_trip {
            self.stats.tick_advantage += 0.15 * (advantage - self.stats.tick_advantage);
            self.stats.round_trip = Some(last - last / 4 + rtt / 4);
        } else {
            self.stats.round_trip = Some(rtt);
            self.stats.tick_advantage = advantage;
        }
        true
    }
}
