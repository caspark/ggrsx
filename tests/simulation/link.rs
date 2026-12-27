use super::{
    Coverage,
    scenario::{IDS, choice},
};
use ggrsx::Tick;
use std::collections::BTreeMap;

/// The simulator never builds or edits a protocol packet. It reads just enough
/// of the Postcard framing to check what the real sender put on the wire.
#[derive(Clone, Copy, Debug)]
pub enum Message {
    Inputs { start: u32, end: u32, ack: u32 },
    Receipt(u32),
    Timing,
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

/// Track the receiver from offered records, independently of whether it
/// emits an ACK. These tiny inputs cannot exhaust the decode byte budget.
#[derive(Default)]
pub struct Prefix {
    pub end: u32,
    waiting: BTreeMap<u32, u32>,
}

impl Prefix {
    pub fn deliver(&mut self, tip: u32, start: u32, end: u32) {
        if end > tip + 128 || end > self.end + 128 {
            return;
        }
        if start > self.end {
            self.waiting.insert(start, end);
            return;
        }
        self.end = self.end.max(end);
        self.resume();
    }

    pub fn resume(&mut self) {
        let mut budget = 128;
        while let Some((&start, &end)) = self.waiting.first_key_value() {
            if start > self.end {
                break;
            }
            if end > self.end {
                if end - start > budget {
                    break;
                }
                budget -= end - start;
                self.end = end;
            }
            self.waiting.pop_first();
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
    pub departed_checksum: u32,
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
                if source != 0 && dest == 0 {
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

    pub fn deliver_reliable(
        &mut self,
        source: usize,
        dest: usize,
        bytes: &[u8],
        run: &mut super::Run<'_>,
    ) {
        let (kind, body) = postcard::take_from_bytes::<u32>(bytes).unwrap();
        match kind {
            0 => run.coverage.busy_prepare = run.clients[dest].busy(),
            4 => {
                // Each Data frame supplies one input. Count it on delivery,
                // then check its value against the original script at replay.
                let ((_, lost, tick), _) =
                    postcard::take_from_bytes::<(u64, u64, u32)>(body).unwrap();
                assert_eq!(lost, IDS[2].0);
                assert!(tick < run.coverage.cutoff.unwrap());
                run.clients[dest].repair(2, tick, &run.reference);
                run.coverage.transferred += 1;
            }
            7 if source == 2 && dest == 0 && run.active == 3 => {
                let (tick, _) = postcard::from_bytes::<(u32, u128)>(body).unwrap();
                self.departed_checksum = tick;
            }
            _ => {}
        }
    }

    pub fn report(&mut self, source: usize, dest: usize, bytes: &[u8], run: &mut super::Run<'_>) {
        let (kind, body) = postcard::take_from_bytes::<u32>(bytes).unwrap();
        if kind == 2 {
            let (_, confirmed) = postcard::from_bytes::<(u64, u32)>(body).unwrap();
            assert_eq!(run.clients[source].frozen, Some(confirmed));
        }
        if kind == 7 {
            assert_eq!(dest, 0);
            let (tick, value) = postcard::from_bytes::<(u32, u128)>(body).unwrap();
            let link = &mut self.links[source][dest];
            assert!(Tick(tick) <= run.clients[source].settled);
            assert_eq!(value, run.reference.states[tick as usize].checksum);
            assert_eq!(tick, link.published + run.scenario.interval);
            link.published = tick;
            run.coverage.checksums += 1;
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
            assert!(ack <= run.clients[source].accepted(dest));
        }

        let link = &mut self.links[source][dest];
        if let Message::Inputs { start, end, .. } = message {
            assert!(start <= link.sent_until, "sender skipped inputs");
            assert!(start >= run.clients[source].acked[dest]);
            assert!(end <= run.clients[source].assigned);
            run.coverage.retries += u64::from(start < link.sent_until);
            run.coverage.split_packets += u64::from(start > run.clients[source].acked[dest]);
            link.sent_until = link.sent_until.max(end);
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
