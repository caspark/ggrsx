use crate::{
    Tick,
    admission::{Key, Period},
    wire::{self, LEAD},
};
use std::{
    collections::{BTreeMap, VecDeque},
    time::Duration,
};

pub(super) const RESEND: Duration = Duration::from_millis(100);
pub(super) const PROBE: Duration = Duration::from_millis(250);

const MAX_RTT: Duration = Duration::from_secs(5);
// Allow several lost exchanges without letting the last slow sample pace
// the whole session indefinitely. Only a matched pong renews this lease.
const SAMPLE_LIFETIME: Duration = PROBE.saturating_mul(8);

/// These measurements describe one remote machine from the local machine's
/// point of view. Guest pairs measure the path through the authority, even
/// with shortcuts. For those pairs `send_from`, `sent_until`, `acked_until`
/// and `unacked_inputs` are zero: guests send receipts to the authority,
/// even for inputs they received directly from another guest.
/// `received_until` includes originals accepted on either path. Until the
/// first matched reply and after two seconds without one, `round_trip` is
/// `None` and `tick_advantage` is zero. Contact alone does not renew them.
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
    /// Last accepted direct contact or timing exchange with this client.
    /// A replayed copy from the authority does not refresh the guest's time.
    pub last_received: Option<Duration>,
    /// The first remote input we have not accepted yet.
    pub received_until: Tick,
    /// The first tick the peer needs us to send directly. The peer may
    /// have replayed earlier ticks from history or obtained initial defaults.
    pub send_from: Tick,
    /// We have handed every record in `[send_from, sent_until)` to the transport.
    pub sent_until: Tick,
    /// The peer has acknowledged `[send_from, acked_until)`. Equality with
    /// `send_from` does not indicate receipt of any direct data.
    pub acked_until: Tick,
}

/// A tentative download belongs only to the authority and its recipient.
/// The winning round remains valid for datagrams delayed past promotion.
#[derive(Default)]
pub(crate) struct Trial {
    pub round: u64,
    pub cut: Tick,
    pub origin: Tick,
    /// A guest copy reached this decoder before our own commitment notice.
    /// The prefix can no longer serve as evidence of host-only delivery.
    pub mixed: bool,
}

/// One guest's progress receiving another guest through the authority.
/// The original encoded records live once, in the source's Receiver.
#[derive(Default)]
pub(crate) struct Forward {
    pub serial: u64,
    pub origin: Tick,
    pub acked: Tick,
    pub sent_until: Tick,
    pub pending_send: bool,
    pub sending: Option<std::ops::Range<Tick>>,
    /// Did the source echo this offer's challenge while still unstarted?
    pub unstarted: Option<bool>,
}

impl Forward {
    pub fn new(period: Period, cut: Tick) -> Self {
        let origin = cut.max(period.first);
        Self {
            serial: period.key.serial,
            origin,
            acked: origin,
            sent_until: origin,
            pending_send: true,
            ..Self::default()
        }
    }
}

/// Each remote machine has its own progress in both directions. For example,
/// the peer may have received our inputs through tick 9 even though we are
/// still waiting for its input for tick 7. We drop this state on departure;
/// the session keeps the inputs it needs to replay earlier ticks separately.
#[derive(Default)]
pub(super) struct Peer {
    pub serial: u64,
    /// Until the authority announces a start, the decoder has no origin.
    pub period: Option<Period>,
    /// Keep the winning stamp to recognize packets already in flight.
    pub trial: Option<Trial>,
    /// Best-effort copies only. Never establish a reliability obligation.
    pub shortcut: bool,
    /// A single pass over the first delay fill, split only at frame boundaries.
    /// No ACK or retry. Later shortcut packets carry the newest values only.
    pub opening: Option<std::ops::Range<Tick>>,
    pub forward: BTreeMap<crate::ClientId, Forward>,
    /// Participation in recovery begins before participation in simulation.
    pub committed: bool,
    /// Use timing samples only after the peer reaches its start.
    pub playing: bool,
    /// The peer has acknowledged all our inputs before this tick.
    pub acked: Tick,
    /// We handed the transport all our inputs before this tick, even if it later
    /// dropped a packet.
    pub sent_until: Tick,
    /// The next send must include every input this peer still needs.
    pub pending_send: bool,
    /// An interrupted send pass continues from the first record still owed.
    pub sending: Option<std::ops::Range<Tick>>,
    /// `rx.until` is the first tick for which we still need this peer’s input.
    pub rx: wire::Receiver,
    /// When our clock reaches this deadline, we retry any unacknowledged inputs.
    pub retry: Duration,
    /// The next probe is due at this time even if the game has stalled.
    pub probe: Duration,
    /// Expiry of the last measured lead, independent of ordinary contact.
    pub sample_deadline: Option<Duration>,
    /// Each unanswered probe records our send time and simulation tick so we can
    /// match the peer’s reply.
    pub probes: VecDeque<(Duration, Tick)>,
    /// The latest valid measurements. We fill in stream counts on request.
    pub stats: NetworkStats,
}

impl Peer {
    pub fn initial(key: Key) -> Self {
        Self {
            serial: key.serial,
            period: Some(Period::initial(key)),
            committed: true,
            playing: true,
            ..Self::default()
        }
    }

    pub fn binding(&self) -> bool {
        self.committed && self.period.is_some()
    }

    pub fn expire_sample(&mut self, now: Duration) {
        if self.sample_deadline.is_some_and(|deadline| now >= deadline) {
            self.sample_deadline = None;
            self.stats.round_trip = None;
            self.stats.tick_advantage = 0.0;
        }
    }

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
    ) -> bool {
        let Some(rtt) = now.checked_sub(sent) else {
            return false;
        };
        let Some(index) = self.probes.iter().position(|&p| p == (sent, start)) else {
            return false;
        };
        if rtt > MAX_RTT || remote.0.abs_diff(end.0) > 2 * LEAD {
            return false;
        }

        self.probes.drain(..=index);
        // A reply may arrive after a long pause before the next timer call.
        // Don't smooth the new measurement against an expired estimate.
        self.expire_sample(now);
        self.sample_deadline = self
            .sample_deadline
            .max(Some(now.saturating_add(SAMPLE_LIFETIME)));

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
