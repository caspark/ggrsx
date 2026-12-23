use crate::{Tick, wire::{self, WINDOW}};
use std::{collections::{BTreeMap, VecDeque}, time::Duration};

pub(super) const RESEND: Duration = Duration::from_millis(100);
pub(super) const PROBE: Duration = Duration::from_millis(250);

#[derive(Clone, Copy, Debug, Default)]
pub struct NetworkStats {
    /// Smoothed probe round trip, absent until the first matched reply.
    pub round_trip: Option<Duration>,
    /// Signed local simulation lead in ticks. Negative means the peer is ahead.
    pub tick_advantage: f64,
    /// Unacknowledged input records, independent of transport queue sizes.
    pub send_queue_len: u32,
}

#[derive(Default)]
pub(super) struct Peer {
    pub acked: Tick,
    pub sent_until: Tick,
    pub pending_send: bool,
    pub rx: wire::Receiver,
    pub retry: Duration,
    pub probe: Duration,
    pub probes: VecDeque<(Duration, Tick)>,
    pub last_seen: Option<Duration>,
    pub interrupted: bool,
    pub stats: NetworkStats,
    pub checksums: BTreeMap<Tick, u128>,
}

impl Peer {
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

        // Estimate the midpoint of the round trip in simulation ticks. Using
        // submitted ticks here would make deliberate input delay look like lag.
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
