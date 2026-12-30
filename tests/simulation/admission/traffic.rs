//! Independent observers for the admission wire. Check actual bytes against
//! the script, including records never sent before archive or repair export.

use super::game::History;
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

#[derive(Clone, Debug)]
pub(super) struct Packet {
    pub from: usize,
    pub to: usize,
    pub round: Option<u64>,
    pub tag: u32,
    pub range: std::ops::Range<u32>,
    pub ack: u32,
    pub bytes: Vec<u8>,
}

impl Packet {
    pub fn inspect(h: &History, from: usize, to: usize, bytes: Vec<u8>) -> Self {
        let ((serial, mut tag), mut data) =
            postcard::take_from_bytes::<(u64, u32)>(&bytes).unwrap();
        assert_eq!(serial, h.players[from].serial.max(h.players[to].serial));
        let mut round = None;
        if tag == 4 {
            let ((number, kind), rest) = postcard::take_from_bytes::<(u64, u32)>(data).unwrap();
            round = Some(number);
            tag = kind;
            data = rest;
        }
        let mut range = 0..0;
        let mut ack = 0;
        match tag {
            0 => {
                let ((start, receipt), mut rest) =
                    postcard::take_from_bytes::<(u32, u32)>(data).unwrap();
                ack = receipt;
                range = start..start;
                while !rest.is_empty() {
                    rest = frame(h, from, range.end, rest);
                    range.end += 1;
                }
                assert!((1..=128).contains(&range.len()));
            }
            1 => ack = read(data),
            2 | 3 => assert!(round.is_none()),
            5 | 6 => assert!(round.is_some() && data.is_empty()),
            _ => panic!("unknown datagram"),
        }
        assert!(ack <= h.players[to].assigned);
        Self {
            from,
            to,
            round,
            tag,
            range,
            ack,
            bytes,
        }
    }
}

/// Record received trial data and reverse evidence separately. A historical
/// basis, or merely offering an ACK to the writer, cannot certify a route.
#[derive(Default)]
pub(super) struct Round {
    pub candidate: Option<usize>,
    pub cut: u32,
    pub sources: BTreeSet<usize>,
    pub delivered: BTreeMap<usize, u32>,
    pub echoes: BTreeSet<usize>,
    pub receipts: BTreeMap<usize, u32>,
    pub votes: BTreeMap<usize, u32>,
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

    pub fn floor(&self, h: &History, i: usize) -> u32 {
        let origin = self.cut.max(h.players[i].first());
        let ack = self.receipts.get(&i).copied().unwrap_or(origin);
        assert!(
            ack > origin || self.echoes.contains(&i),
            "missing direct evidence for {i}"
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

    pub fn offer(&mut self, p: &Packet) {
        if self.sealed.is_some() {
            return;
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
