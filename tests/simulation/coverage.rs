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
    pub resumed: u64,
    pub busy_timer: u64,
    pub busy_packet: u64,
    pub checksums: u64,
    pub stalls: u64,
    pub blocked: u64,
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
    pub no_batch_confirm: u64,
    pub steps: u64,
    pub split_packets: u64,
    pub held_then_acked: bool,
    pub stalled_then_acked: bool,
    pub busy_loss: bool,
    pub busy_prepare: bool,
    pub transferred: u32,
    pub departed_checksum_ahead: bool,
    pub unequal_freeze: bool,
    pub cutoff: Option<u32>,
    pub departures: u64,
    pub departure_corrections: u64,
}

impl Coverage {
    /// Each event counts a whole run at most once. A thousand lost packets
    /// in one partition are not evidence of a thousand different histories.
    pub fn record(&self, tc: &TestCase) {
        for (label, reached) in [
            ("guest received prepare during a batch", self.busy_prepare),
            (
                "transferred a missing input during recovery",
                self.transferred > 0,
            ),
            (
                "received a checksum past the final cutoff",
                self.departed_checksum_ahead,
            ),
            (
                "lost a guest while the authority was simulating",
                self.busy_loss,
            ),
            (
                "survivors froze at different confirmations",
                self.unequal_freeze,
            ),
            ("lost a packet at or beyond tick 32", self.late_loss > 0),
            ("delivered out of order", self.reordered > 0),
            (
                "withheld receipts and later caught up",
                self.held_then_acked,
            ),
            (
                "recovered a full window after losing a new receipt",
                self.stalled_then_acked,
            ),
            (
                "sent an input packet starting past the latest ACK",
                self.split_packets > 0,
            ),
            ("stalled before collecting controls", self.blocked > 0),
            ("filled all 128 resend slots", self.backlog == 128),
            ("corrected an input prediction", self.rollback > 0),
            ("corrected membership", self.departure_corrections > 0),
            ("corrected at least eight ticks", self.rollback >= 8),
            ("corrected without advancing", self.corrections_only > 0),
            ("confirmed without a batch", self.no_batch_confirm > 0),
            ("received a correction during a batch", self.invalidated > 0),
            (
                "replayed unchanged inputs and corrected a prediction in one batch",
                self.replay_correction > 0,
            ),
            (
                "changed a checksum inside the verified replay window",
                self.replaced > 0,
            ),
            (
                "protected an edge or command and also reduced delay",
                self.protected > 0 && self.skips > 0,
            ),
        ] {
            if reached {
                tc.event(label);
            }
        }
        tc.event_value("sends during faults", self.varied as f64);
        tc.event_value(
            "last tick with network faults enabled",
            self.last_varied.into(),
        );
        tc.event_value(
            "percentage of sends during faults",
            100. * self.varied as f64 / self.sent as f64,
        );
        tc.event_value("greatest prediction depth", self.prediction.into());
        tc.event_value("deepest correction", self.rollback.into());
        tc.event_value("peak outstanding inputs", self.backlog.into());
    }
}
