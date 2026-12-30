//! Observers for original datagrams and FIFO messages. The simulator sends
//! production bytes. Observing headers doesn't require decoding an input.

use super::scenario::{choice, index};
use ggrsx::{ClientId, Departure};
use std::{collections::BTreeMap, time::Duration};

#[derive(Debug, Clone, Copy)]
pub enum Message {
    Inputs { start: u32, end: u32, ack: u32 },
    Receipt(u32),
    Ping(u32),
    Pong(u32),
}

impl Message {
    pub fn read(bytes: &[u8], records: &mut Vec<Vec<u8>>) -> Self {
        let (kind, body) = postcard::take_from_bytes::<u32>(bytes).unwrap();
        match kind {
            0 => {
                let ((start, ack), mut data) =
                    postcard::take_from_bytes::<(u32, u32)>(body).unwrap();
                let mut end = start;
                while !data.is_empty() {
                    let (size, rest) = postcard::take_from_bytes::<u32>(data).unwrap();
                    let remaining = &rest[size as usize..];
                    let record = &data[..data.len() - remaining.len()];
                    if end as usize == records.len() {
                        records.push(record.to_vec());
                    }
                    assert_eq!(records[end as usize], record, "changed original encoding");
                    data = remaining;
                    end += 1;
                }
                assert!((1..=128).contains(&(end - start)));
                Self::Inputs { start, end, ack }
            }
            1 => Self::Receipt(postcard::from_bytes(body).unwrap()),
            2 => Self::Ping(postcard::from_bytes::<(Duration, u32)>(body).unwrap().1),
            3 => Self::Pong(
                postcard::from_bytes::<(Duration, u32, u32)>(body)
                    .unwrap()
                    .2,
            ),
            _ => panic!("unexpected datagram {kind}"),
        }
    }

    pub fn receipt(self) -> Option<u32> {
        match self {
            Self::Inputs { ack, .. } | Self::Receipt(ack) => Some(ack),
            _ => None,
        }
    }
}

#[derive(Debug, Clone)]
pub struct Packet {
    pub source: usize,
    pub dest: usize,
    pub sequence: u64,
    pub bytes: Vec<u8>,
    pub message: Message,
}

/// For each incoming direction, track the consecutive records offered and
/// their associated receipts. These small controls never hit the byte limit.
#[derive(Default, Debug)]
pub struct Prefix {
    pub until: u32,
    pub ack: u32,
    waiting: BTreeMap<(u32, u32), u32>,
}

impl Prefix {
    pub fn receive(&mut self, assigned: u32, packet: Message) {
        match packet {
            Message::Inputs { start, end, ack } => {
                assert!(ack <= assigned);
                // Every generated record comes from an honest sender. Its
                // assignment and the available basis must fit the pair bound.
                assert!(end <= assigned + 255 && end <= self.until + 510);
                if start > self.until {
                    // An overlapping retry may extend the range, or offer a
                    // newer receipt for exactly the same immutable records.
                    if let Some(old) = self.waiting.get_mut(&(start, end)) {
                        *old = (*old).max(ack);
                    } else if self.waiting.len() < 128 {
                        self.waiting.insert((start, end), ack);
                    }
                } else {
                    self.ack = self.ack.max(ack);
                    self.until = self.until.max(end);
                    self.resume(128 - (end - start));
                }
            }
            Message::Receipt(ack) => {
                assert!(ack <= assigned);
                self.ack = self.ack.max(ack);
            }
            _ => (),
        }
    }

    pub fn resume(&mut self, mut remaining: u32) {
        // Even covered overlaps need validation before their receipt counts.
        while let Some((&(start, end), &ack)) = self.waiting.first_key_value() {
            if start > self.until || end - start > remaining {
                break;
            }
            remaining -= end - start;
            self.waiting.pop_first();
            if start + 510 >= self.until {
                self.ack = self.ack.max(ack);
                self.until = self.until.max(end);
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Control {
    Stop(usize, u32, Departure, bool),
    Data(usize, u32),
    Report(usize, u32),
    Commit(usize, u32),
    Checksum(u32, u128),
    Leave(u32),
    Kicked,
    End,
}

impl Control {
    pub fn read(bytes: &[u8], originals: &[Vec<Vec<u8>>]) -> Self {
        assert!(bytes.len() <= 65535);
        let (tag, body) = postcard::take_from_bytes::<u32>(bytes).unwrap();
        match tag {
            0..=3 => {
                let ((id, serial, tick), tail) =
                    postcard::take_from_bytes::<(ClientId, u64, u32)>(body).unwrap();
                assert!(serial > 0);
                let i = index(id);
                match tag {
                    0 => {
                        let ((reason, known, first), rest) =
                            postcard::take_from_bytes::<(u32, bool, Option<u32>)>(tail).unwrap();
                        assert_eq!(first, Some(0));
                        assert!(rest.is_empty());
                        let reason = match reason {
                            0 => Departure::Left,
                            1 => Departure::Kicked,
                            2 => Departure::Lost,
                            _ => panic!("unexpected Stop reason"),
                        };
                        Self::Stop(i, tick, reason, known)
                    }
                    1 => {
                        assert_eq!(tail, originals[i][tick as usize], "repair changed a record");
                        Self::Data(i, tick)
                    }
                    2 if tail.is_empty() => Self::Report(i, tick),
                    3 if tail.is_empty() => Self::Commit(i, tick),
                    _ => panic!("trailing bytes"),
                }
            }
            4 => {
                let (pair, rest) = postcard::take_from_bytes::<(u32, u128)>(body).unwrap();
                assert!(rest.is_empty());
                Self::Checksum(pair.0, pair.1)
            }
            5 => {
                let (end, rest) = postcard::take_from_bytes(body).unwrap();
                assert!(rest.is_empty());
                Self::Leave(end)
            }
            6 if body.is_empty() => Self::Kicked,
            7 if body.is_empty() => Self::End,
            _ => panic!("unexpected control {bytes:?}"),
        }
    }
}

#[derive(Default)]
pub struct Link {
    pub latest: u64,
    pub withheld: Option<u32>,
    pub windows: u8,
    pub losses: u8,
    pub delays: u64,
}

impl Link {
    pub fn faults(
        &mut self,
        now: u64,
        settings: &super::Scenario,
        packet: &Packet,
    ) -> Option<(u64, Option<u64>)> {
        let source = packet.source;
        let dest = packet.dest;
        let direction = choice(settings.seed ^ 0x1111, (source * 4 + dest) as u64);
        let roll = choice(direction, packet.sequence);
        let elapsed = now - settings.start_ms;
        let length = settings.heal_ms - settings.start_ms;
        let phase = 1 << (elapsed * 4 / length);
        self.windows |= phase;
        let partition = (source == 0 || dest == 0) && phase == 2;
        let reverse = source == 1 && dest == 0 && phase == 4;
        let burst = (elapsed + direction % 317) % 317 < 45;
        if partition || reverse || burst || roll % 100 < settings.loss_percent {
            self.losses |= phase;
            return None;
        }
        let delay = 1 + direction % 33 + (roll >> 8) % (settings.jitter_ms + 1);
        self.delays |= 1 << (delay % 64);
        let duplicate = (roll >> 32)
            .is_multiple_of(7)
            .then_some(1 + (roll >> 40) % 100);
        Some((delay, duplicate))
    }
}
