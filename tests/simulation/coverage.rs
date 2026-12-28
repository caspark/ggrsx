use hegel::TestCase;

#[derive(Default, Debug)]
pub struct Coverage {
    pub sent: u64,
    pub varied: u64,
    pub last_varied: u32,
    pub dropped: u64,
    pub late_loss: u64,
    pub duplicates: u64,
    pub reordered: u64,
    pub busy_timer: u64,
    pub busy_packet: u64,
    pub checksums: u64,
    pub stalls: u64,
    pub retries: u64,
    pub backlog: u32,
    pub prediction: u32,
    pub rollback: u32,
    pub corrections_only: u64,
    pub replay_correction: u64,
    pub invalidated: u64,
    pub replaced: u64,
    pub protected: u64,
    pub skips: u64,
    pub padding: u64,
    pub grouped: u64,
    pub stale_attempts: u64,
    pub steps: u64,
    pub split_packets: u64,
    pub held_then_acked: bool,
    pub busy_loss: bool,
    pub busy_stop: bool,
    pub transferred: u32,
    pub departures: u64,
    pub departure_corrections: u64,
    pub coalesced: u64,
    pub delayed_local: u64,
    pub evictions: u64,
    pub simultaneous: [u32; 2],
    pub longest_writer_wait: u64,
}

impl Coverage {
    pub fn record(&self, tc: &TestCase) {
        for (label, reached) in [
            ("Stop during execution", self.busy_stop),
            ("reliable repair delivered", self.transferred > 0),
            ("loss with authority busy", self.busy_loss),
            ("lost a packet at or beyond tick 32", self.late_loss > 0),
            ("delivered out of order", self.reordered > 0),
            (
                "withheld receipts and later caught up",
                self.held_then_acked,
            ),
            ("split outstanding window", self.split_packets > 0),
            ("beyond 128 outstanding", self.backlog > 128),
            ("corrected at least eight ticks", self.rollback >= 8),
            ("corrected without advancing", self.corrections_only > 0),
            ("corrected membership", self.departure_corrections > 0),
            (
                "attempt while newer facts in transit",
                self.stale_attempts > 0,
            ),
            (
                "serviced multiple arrivals before polling events",
                self.grouped > 0,
            ),
            ("outstanding predictions invalidated", self.invalidated > 0),
            (
                "unchanged replay and correction together",
                self.replay_correction > 0,
            ),
            ("changed verified checksum", self.replaced > 0),
            (
                "protected an input and also reduced delay",
                self.protected > 0 && self.skips > 0,
            ),
            ("coalesced receiver publications", self.coalesced > 0),
            ("two outstanding local messages", self.delayed_local > 0),
            (
                "both orders of simultaneous completion and arrival",
                !self.simultaneous.contains(&0),
            ),
        ] {
            if reached {
                tc.event(label);
            }
        }
        tc.event_value("sends during faults", self.varied as f64);
        tc.event_value("last tick during faults", self.last_varied.into());
        tc.event_value(
            "percentage of sends during faults",
            100. * self.varied as f64 / self.sent as f64,
        );
        tc.event_value("greatest prediction depth", self.prediction.into());
        tc.event_value("deepest correction", self.rollback.into());
        tc.event_value("peak outstanding inputs", self.backlog.into());
        tc.event_value(
            "longest scheduled reliable write (ms)",
            self.longest_writer_wait as f64,
        );
    }
}
