use super::{Coverage, scenario::choice};
use ggrsx::Tick;
use std::collections::BTreeMap;

/// The simulator never builds or edits a protocol packet. It reads just enough
/// of the Postcard framing to check what the real sender put on the wire.
#[derive(Clone, Copy, Debug)]
pub enum Message {
    Inputs { start: u32, end: u32, ack: u32 },
    Receipt(u32),
    Timing,
    Checksum(u32, u128),
    Departure,
}

impl Message {
    pub fn read(bytes: &[u8]) -> Self {
        let (kind, body) = postcard::take_from_bytes::<u32>(bytes).unwrap();
        match kind {
            0 => {
                let ((start, ack), mut data) =
                    postcard::take_from_bytes::<(u32, u32)>(body).unwrap();
                let mut end = start;
                while !data.is_empty() {
                    let (length, rest) = postcard::take_from_bytes::<u32>(data).unwrap();
                    data = &rest[length as usize..];
                    end += 1;
                }
                assert!((1..=128).contains(&(end - start)));
                Self::Inputs { start, end, ack }
            }
            1 => Self::Receipt(postcard::from_bytes(body).unwrap()),
            2 | 3 => Self::Timing,
            4 => {
                let (tick, checksum) = postcard::from_bytes(body).unwrap();
                Self::Checksum(tick, checksum)
            }
            5 => Self::Departure,
            _ => panic!("unknown packet type {kind}"),
        }
    }

    fn receipt(self) -> Option<u32> {
        match self {
            Self::Inputs { ack, .. } | Self::Receipt(ack) => Some(ack),
            _ => None,
        }
    }
}

pub struct Packet {
    pub source: usize,
    pub dest: usize,
    sequence: u64,
    pub bytes: Vec<u8>,
    pub message: Message,
}

#[derive(Default)]
struct Link {
    sent: u64,
    latest: u64,
    sent_until: u32,
    /// No receiver can know an input until at least one copy has arrived.
    arrived: Vec<bool>,
    contiguous: u32,
    /// The reverse link has carried a receipt for all inputs before this tick.
    acknowledged: u32,
    /// A dropped receipt would have advanced this sender past its last known tick.
    withheld: Option<u32>,
    stalled: bool,
    /// Each peer should get one report per scheduled snapshot, even after replay.
    published: u32,
}

#[derive(Default)]
pub struct Network {
    links: [[Link; 3]; 3],
    pub arrivals: BTreeMap<u64, Vec<Packet>>,
}

impl Network {
    pub fn received(&self, source: usize, dest: usize) -> u32 {
        self.links[source][dest].contiguous
    }

    pub fn acknowledged(&self, source: usize, dest: usize) -> u32 {
        self.links[source][dest].acknowledged
    }

    pub fn check_publication(&self, count: usize, goal: u32, interval: u32) {
        if interval == 0 {
            return;
        }
        for (source, links) in self.links[..count].iter().enumerate() {
            for (dest, link) in links[..count].iter().enumerate() {
                if source != dest {
                    assert!(
                        link.published >= goal - goal % interval,
                        "missing checksum from {source} to {dest} through {goal}"
                    );
                }
            }
        }
    }

    pub fn observe_progress(
        &mut self,
        source: usize,
        dest: usize,
        ack: u32,
        blocked: bool,
        coverage: &mut Coverage,
    ) {
        let link = &mut self.links[source][dest];
        if let Some(missing) = link.withheld {
            if ack >= missing {
                coverage.held_then_acked = true;
                coverage.stalled_then_acked |= link.stalled;
                link.withheld = None;
                link.stalled = false;
            } else if blocked {
                link.stalled = true;
            }
        }
    }

    pub fn deliver(&mut self, packet: &Packet, coverage: &mut Coverage) {
        let link = &mut self.links[packet.source][packet.dest];
        coverage.reordered += u64::from(packet.sequence < link.latest);
        link.latest = link.latest.max(packet.sequence);
        if let Message::Inputs { start, end, .. } = packet.message {
            if end as usize > link.arrived.len() {
                link.arrived.resize(end as usize, false);
            }
            link.arrived[start as usize..end as usize].fill(true);
            while link.arrived.get(link.contiguous as usize) == Some(&true) {
                link.contiguous += 1;
            }
        }
        if let Some(ack) = packet.message.receipt() {
            let reverse = &mut self.links[packet.dest][packet.source];
            reverse.acknowledged = reverse.acknowledged.max(ack);
        }
    }

    pub fn send(
        &mut self,
        now: u64,
        source: usize,
        dest: usize,
        bytes: Vec<u8>,
        run: &mut super::Run<'_>,
    ) {
        let message = Message::read(&bytes);
        let scenario = run.scenario;
        let tip = run.clients[source].session.next_tick().0;
        assert!(bytes.len() <= scenario.limit);
        if let Some(ack) = message.receipt() {
            assert!(
                ack <= self.received(dest, source),
                "receipt for undelivered inputs {ack}"
            );
            run.clients[source].note_receipt(dest, ack, &run.reference);
        }

        let link = &mut self.links[source][dest];
        match message {
            Message::Inputs { start, end, .. } => {
                assert!(start <= link.sent_until, "sender skipped inputs");
                assert!(start >= run.clients[source].acked[dest]);
                assert!(end <= run.clients[source].assigned);
                run.coverage.retries += u64::from(start < link.sent_until);
                run.coverage.split_packets += u64::from(start > run.clients[source].acked[dest]);
                link.sent_until = link.sent_until.max(end);
            }
            Message::Departure => {
                assert!(scenario.departure);
                run.coverage.departures += 1;
                if run.coverage.departures == 1 {
                    // The second survivor must learn of the departure from a retry.
                    return;
                }
            }
            Message::Checksum(tick, value) => {
                assert!(Tick(tick) <= run.clients[source].session.confirmed_until());
                assert!(
                    tick > 0 && scenario.interval != 0 && tick.is_multiple_of(scenario.interval)
                );
                assert_eq!(value, run.reference.states[tick as usize].checksum);
                assert_eq!(
                    tick,
                    link.published + scenario.interval,
                    "skipped or duplicated checksum"
                );
                link.published = tick;
                run.coverage.checksums += 1;
            }
            _ => {}
        }

        link.sent += 1;
        run.coverage.sent += 1;
        let direction = choice(scenario.seed, (source * 3 + dest) as u64);
        let roll = choice(direction, link.sent);
        let impaired = (scenario.start_ms..scenario.heal_ms).contains(&now);
        let delay = if impaired {
            run.coverage.varied += 1;
            run.coverage.last_varied = run.coverage.last_varied.max(tip);
            let elapsed = now - scenario.start_ms;
            let length = scenario.heal_ms - scenario.start_ms;

            // Isolate one machine in both directions, then block only B → A.
            // That also withholds receipts piggybacked on B's input packets.
            let partition =
                (source == 0 || dest == 0) && (length / 4..length / 2).contains(&elapsed);
            let reverse =
                source == 1 && dest == 0 && (length / 2..3 * length / 4).contains(&elapsed);
            let burst = (elapsed + direction % 317) % 317 < 45;
            if partition || reverse || burst || roll % 100 < scenario.loss_percent {
                run.coverage.dropped += 1;
                run.coverage.late_loss += u64::from(tip >= 32);

                // B may be repeating an old receipt. Count only a loss that
                // hides new progress from A. Later, check A’s statistics to
                // see when it learns that those inputs got through.
                if reverse && let Some(ack) = message.receipt() {
                    let forward = &mut self.links[dest][source];
                    if ack > forward.acknowledged {
                        forward.withheld.get_or_insert(ack);
                    }
                }
                return;
            }
            1 + direction % 33 + (roll >> 8) % (scenario.jitter_ms + 1)
        } else {
            1
        };

        // Batch arrivals at the receiving application's next network poll.
        // Timers still have their own deadlines, including while a worker runs.
        let cadence = scenario.players[dest].poll_ms;
        let delivery = |delay: u64| (now + delay).div_ceil(cadence) * cadence;
        let packet = Packet {
            source,
            dest,
            sequence: link.sent,
            bytes,
            message,
        };
        if impaired && (roll >> 32).is_multiple_of(7) {
            run.coverage.duplicates += 1;
            self.arrivals
                .entry(delivery(1 + (roll >> 40) % 100))
                .or_default()
                .push(Packet {
                    bytes: packet.bytes.clone(),
                    ..packet
                });
        }
        self.arrivals
            .entry(delivery(delay))
            .or_default()
            .push(packet);
    }
}
