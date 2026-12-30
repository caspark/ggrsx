//! Independent observers for the admission wire. Check actual bytes against
//! the script, including records never sent before archive or repair export.

use super::game::History;
use crate::wire::{self, Kind, Section};
use ggrsx::ClientId;
use std::collections::{BTreeMap, BTreeSet};

pub(super) type Key = (ClientId, u64);
pub(super) type Period = (Key, Option<u32>, u32, u32);

pub(super) fn read<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> T {
    let (t, rest) = postcard::take_from_bytes(bytes).unwrap();
    assert!(rest.is_empty());
    t
}

pub(super) fn frame<'a>(h: &History, i: usize, n: u32, bytes: &'a [u8]) -> &'a [u8] {
    let p = &h.players[i];
    assert!((p.first()..p.assigned).contains(&n));
    let mut data = bytes;
    if i == 0
        && let Some(new) = h.marker(n)
    {
        let joined = &h.players[new];
        let (marker, rest) = postcard::take_from_bytes::<(u8, Key, u8, u8)>(data).unwrap();
        assert_eq!(
            marker,
            (
                0,
                (joined.id, joined.serial),
                joined.policy.lead,
                joined.policy.prefix
            )
        );
        data = rest;
    }
    let mut delta = postcard::to_allocvec(p.input(n)).unwrap();
    if n > p.first() {
        let previous = postcard::to_allocvec(p.input(n - 1)).unwrap();
        for (byte, base) in delta.iter_mut().zip(previous) {
            *byte ^= base;
        }
    }
    let (record, rest) = postcard::take_from_bytes::<&[u8]>(data).unwrap();
    assert_eq!(
        record,
        bitfield_rle::encode(delta),
        "wrong delta on {i} at {n}"
    );
    rest
}

/// A packed history write is still one transport event. Expose the logical
/// records for independent observation, not for separate delivery.
pub(super) fn history_items(bytes: &[u8]) -> Vec<&[u8]> {
    if bytes[0] != 25 {
        return vec![bytes];
    }
    assert!(bytes.len() <= 2048);
    let mut data = &bytes[1..];
    let mut items = vec![];
    while !data.is_empty() {
        let before = data;
        data = match data[0] {
            11 => {
                let (_, mut rest) = postcard::take_from_bytes::<(Key, u32)>(&data[1..]).unwrap();
                wire::frame(&mut rest);
                rest
            }
            12 => {
                postcard::take_from_bytes::<(Key, u32)>(&data[1..])
                    .unwrap()
                    .1
            }
            13 => {
                postcard::take_from_bytes::<(u32, Option<u128>)>(&data[1..])
                    .unwrap()
                    .1
            }
            tag => panic!("unexpected packed control {tag}"),
        };
        items.push(&before[..before.len() - data.len()]);
    }
    assert!((2..=32).contains(&items.len()));
    items
}

#[derive(Clone, Debug)]
pub(super) struct Run {
    pub source: usize,
    pub range: std::ops::Range<u32>,
    pub trial: Option<u64>,
    // Actual authority records, indexed by their position on its stream.
    openings: Vec<(u32, usize, u32)>,
}

#[derive(Clone, Debug)]
pub(super) struct Packet {
    pub from: usize,
    pub to: usize,
    pub runs: Vec<Run>,
    pub receipts: Vec<(usize, u32, Option<u64>)>,
    pub shortcut_timing: bool,
    pub probe: Option<u64>,
    pub echo: Option<(u64, bool)>,
    pub bytes: Vec<u8>,
}

impl Packet {
    pub fn inspect(h: &History, from: usize, to: usize, bytes: Vec<u8>) -> Self {
        let generation = h.players[from].serial.max(h.players[to].serial);
        let owner = |serial| h.players.iter().position(|p| p.serial == serial).unwrap();
        let mut runs = vec![];
        let mut receipts = vec![];
        let mut shortcut_timing = false;
        let mut probe = None;
        let mut echo = None;
        for section in wire::inspect(&bytes, generation) {
            match section {
                Section::Run {
                    serial,
                    start,
                    count,
                    kind,
                    mut frames,
                } => {
                    let source = owner(serial);
                    assert_ne!(source, to);
                    let trial = match kind {
                        Kind::Primary(ack) => {
                            assert!(from == 0 || to == 0);
                            assert_eq!(source, from);
                            assert!(ack <= h.players[to].assigned);
                            None
                        }
                        Kind::Copy => {
                            assert!(source != 0 && to != 0 && (from == 0 || from == source));
                            None
                        }
                        Kind::Trial(round) => {
                            assert_eq!(from, 0);
                            Some(round)
                        }
                    };
                    let range = start..start + count;
                    let mut openings = vec![];
                    for tick in range.clone() {
                        if source == 0 && frames[0] == 0 {
                            let ((_, (id, serial), lead, prefix), _) =
                                postcard::take_from_bytes::<(u8, Key, u8, u8)>(frames).unwrap();
                            let first = tick + u32::from(lead) + u32::from(prefix);
                            openings.push((tick, h.key(id, serial), first));
                        }
                        frames = frame(h, source, tick, frames);
                    }
                    assert!(frames.is_empty());
                    runs.push(Run {
                        source,
                        range,
                        trial,
                        openings,
                    });
                }
                Section::Have {
                    serial,
                    until,
                    round,
                } => {
                    let source = owner(serial);
                    assert!(to == 0 || (from == 0 && source == to && round.is_none()));
                    assert_ne!(source, from);
                    assert!(until <= h.players[source].assigned);
                    receipts.push((source, until, round));
                }
                Section::Probe(number) => {
                    assert_eq!(from, 0);
                    probe = Some(number);
                }
                Section::Echo(number, future) => {
                    assert_eq!(to, 0);
                    echo = Some((number, future));
                }
                Section::ShortcutTiming => {
                    assert!(from != 0 && to != 0);
                    shortcut_timing = true;
                }
                Section::Timing { .. } => assert!(from == 0 || to == 0),
            }
        }
        Self {
            from,
            to,
            runs,
            receipts,
            shortcut_timing,
            probe,
            echo,
            bytes,
        }
    }

    pub fn own(&self) -> Option<&Run> {
        self.runs.iter().find(|r| r.source == self.from)
    }

    pub fn carries(&self, tick: u32) -> bool {
        self.own().is_some_and(|r| r.range.contains(&tick))
    }

    pub fn ack(&self, source: usize) -> Option<(u32, Option<u64>)> {
        self.receipts
            .iter()
            .find_map(|&(i, n, round)| (i == source).then_some((n, round)))
    }
}

/// Record received trial data and reverse evidence separately. A historical
/// basis, or merely offering an ACK to the writer, cannot certify a route.
#[derive(Default)]
pub(super) struct Round {
    pub candidate: Option<usize>,
    pub cut: u32,
    pub sources: BTreeSet<usize>,
    // Bound learner receipts by what Alice alone delivered. Only receipts
    // returned before commitment can qualify this round.
    pub host_only: BTreeMap<usize, Incoming>,
    pub echoes: BTreeSet<usize>,
    pub receipts: BTreeMap<usize, u32>,
    pub probed: BTreeSet<usize>,
    pub future: BTreeSet<usize>,
    pub armed_sent: bool,
    pub armed_received: bool,
    pub ready: bool,
}

impl Round {
    pub fn identify(&mut self, candidate: usize, cut: u32) {
        if let Some(previous) = self.candidate {
            assert_eq!((previous, self.cut), (candidate, cut));
        }
        self.candidate = Some(candidate);
        self.cut = cut;
    }

    pub fn authority_floor(&self, h: &History) -> u32 {
        // The grant includes current sources and closed tails that reach H.
        // Acknowledging just the first input above H can miss a later marker.
        let last = h
            .players
            .iter()
            .enumerate()
            .filter(|(i, p)| {
                p.applied && (self.sources.contains(i) || p.end.is_some_and(|end| end >= self.cut))
            })
            .filter_map(|(_, p)| p.marker)
            .fold(self.cut, u32::max);
        let ack = self.receipts[&0];
        assert!(
            ack > last,
            "authority receipt {ack} misses decision at {last}"
        );
        ack.min(self.cut + 255)
    }
}

/// Closing a hole offers a consecutive range, but the receiver may defer
/// whole packets to timer service. Neither cursor implies game publication.
#[derive(Default)]
pub(super) struct Incoming {
    pub offered: u32,
    pub accepted: u32,
    waiting: BTreeSet<u32>,
    pub openings: BTreeMap<u32, (usize, u32)>,
    pub sealed: Option<u32>,
}

impl Incoming {
    pub fn at(until: u32) -> Self {
        Self {
            offered: until,
            accepted: until,
            ..Self::default()
        }
    }

    pub fn observe(&mut self, until: u32) {
        assert!(
            (self.accepted..=self.offered).contains(&until),
            "receipt {until} outside {}..={}",
            self.accepted,
            self.offered
        );
        self.accepted = until;
    }

    pub fn offer(&mut self, p: &Run) {
        if self.sealed.is_some() {
            return;
        }
        for &(tick, source, first) in &p.openings {
            if tick >= self.accepted {
                self.openings.insert(tick, (source, first));
            }
        }
        self.waiting
            .extend(p.range.clone().filter(|&n| n >= self.offered));
        while self.waiting.remove(&self.offered) {
            self.offered += 1;
        }
    }
}

pub(super) struct Recovery {
    pub first: Option<u32>,
    pub initial: u32,
    pub received: u32,
    pub waiting: BTreeSet<usize>,
}
