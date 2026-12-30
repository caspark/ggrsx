//! Observers for original datagrams and FIFO messages. The simulator sends
//! production bytes. Observing headers doesn't require decoding an input.

use super::scenario::{IDS, choice, index};
use super::wire::{Kind, Section, inspect};
use ggrsx::{ClientId, Departure};
use std::collections::BTreeMap;

#[derive(Debug, Clone, Copy)]
pub enum Message {
    Inputs {
        source: usize,
        start: u32,
        end: u32,
        ack: u32,
    },
    Have {
        source: usize,
        until: u32,
    },
    Receipt(u32),
    ShortcutTiming,
    Timing {
        tip: u32,
        forwarded: bool,
    },
}

impl Message {
    pub fn read(
        bytes: &[u8],
        from: usize,
        to: usize,
        players: usize,
        originals: &[Vec<Vec<u8>>],
    ) -> Vec<Self> {
        let ids = &IDS[..players];
        let serial = |i: usize| ids.iter().filter(|&&id| id <= ids[i]).count() as u64;
        let owner = |s| (0..players).find(|&i| serial(i) == s).unwrap();
        inspect(bytes, serial(from).max(serial(to)))
            .into_iter()
            .map(|section| match section {
                Section::ShortcutTiming => {
                    assert!(from != 0 && to != 0);
                    Self::ShortcutTiming
                }
                Section::Timing { tip, via } => {
                    assert!(from == 0 || to == 0);
                    if let Some(peer) = via {
                        assert!(owner(peer) != 0 && owner(peer) != from.max(to));
                    }
                    Self::Timing {
                        tip,
                        forwarded: from == 0 && via.is_some(),
                    }
                }
                Section::Run {
                    kind,
                    serial,
                    start,
                    count,
                    mut frames,
                } => {
                    let source = owner(serial);
                    let ack = match kind {
                        Kind::Primary(ack) => {
                            assert_eq!(source, from);
                            assert!(from == 0 || to == 0);
                            ack
                        }
                        Kind::Copy => {
                            assert!(source != 0 && source != to && to != 0);
                            assert!(from == 0 || from == source);
                            0
                        }
                        Kind::Trial(_) => panic!("trial in a starting roster"),
                    };
                    let end = start + count;
                    for tick in start..end {
                        frames = frames
                            .strip_prefix(originals[source][tick as usize].as_slice())
                            .expect("changed original record");
                    }
                    assert!(frames.is_empty());
                    Self::Inputs {
                        source,
                        start,
                        end,
                        ack,
                    }
                }
                Section::Have {
                    round: None,
                    serial,
                    until,
                } => {
                    let source = owner(serial);
                    assert!(from == 0 || to == 0);
                    if source == to {
                        Self::Receipt(until)
                    } else {
                        Self::Have { source, until }
                    }
                }
                _ => panic!("admission traffic in a starting roster"),
            })
            .collect()
    }
}

#[derive(Debug, Clone)]
pub struct Packet {
    /// The sender of the physical datagram, not necessarily the player.
    pub source: usize,
    pub dest: usize,
    pub sequence: u64,
    pub bytes: Vec<u8>,
    pub messages: Vec<Message>,
}

impl Packet {
    /// Only a mandatory pair can advance the sender's own receipt cursor.
    pub fn receipt(&self) -> Option<u32> {
        if self.source != 0 && self.dest != 0 {
            return None;
        }
        self.messages
            .iter()
            .filter_map(|m| match *m {
                Message::Inputs { source, ack, .. } if source == self.source => Some(ack),
                Message::Receipt(ack) => Some(ack),
                _ => None,
            })
            .max()
    }

    pub fn run(&self, original: usize) -> Option<(u32, u32, u32)> {
        self.messages.iter().find_map(|m| match *m {
            Message::Inputs {
                source,
                start,
                end,
                ack,
            } if source == original => Some((start, end, ack)),
            _ => None,
        })
    }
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
    pub fn receive(&mut self, assigned: u32, packet: Message, history: u32, remaining: &mut u32) {
        match packet {
            Message::Inputs {
                start, end, ack, ..
            } => {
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
                    self.resume(remaining, history);
                }
            }
            Message::Receipt(ack) => {
                assert!(ack <= assigned);
                self.ack = self.ack.max(ack);
            }
            _ => (),
        }
    }

    pub fn resume(&mut self, remaining: &mut u32, history: u32) {
        // Even covered overlaps need validation before their receipt counts.
        while let Some((&(start, end), &ack)) = self.waiting.first_key_value() {
            if start > self.until || end - start > *remaining {
                break;
            }
            *remaining -= end - start;
            self.waiting.pop_first();
            if start + history >= self.until {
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
