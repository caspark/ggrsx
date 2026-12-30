//! Decode physical envelopes independently of the network, without splitting
//! an aggregate into separately deliverable (or separately losable) packets.

use ggrsx::ClientId;
use serde::de::DeserializeOwned;
use std::time::Duration;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Primary(u32),
    Copy,
    Trial(u64),
}

#[derive(Debug, Clone, Copy)]
pub enum Section<'a> {
    Run {
        kind: Kind,
        serial: u64,
        start: u32,
        count: u32,
        frames: &'a [u8],
    },
    Have {
        round: Option<u64>,
        serial: u64,
        until: u32,
    },
    Timing {
        tip: u32,
        via: Option<u64>,
    },
    ShortcutTiming,
    Probe(u64),
    Echo(u64, bool),
}

fn take<T: DeserializeOwned>(data: &mut &[u8]) -> T {
    let (value, rest) = postcard::take_from_bytes(data).unwrap();
    *data = rest;
    value
}

pub fn frame(data: &mut &[u8]) {
    let mut size = take::<u32>(data);
    if size == 0 {
        take::<(ClientId, u64, u8, u8)>(data);
        size = take(data);
    }
    assert!(size > 0);
    *data = &data[size as usize..];
}

pub fn inspect(mut data: &[u8], generation: u64) -> Vec<Section<'_>> {
    let distribution = data[0] == 0;
    if distribution {
        data = &data[1..];
    }
    assert_eq!(take::<u64>(&mut data), generation);
    if !distribution {
        let section = match take::<u8>(&mut data) {
            tag @ (2 | 3) => {
                take::<Duration>(&mut data);
                if tag == 3 {
                    take::<u32>(&mut data);
                }
                Section::Timing {
                    tip: take(&mut data),
                    via: (!data.is_empty()).then(|| take(&mut data)),
                }
            }
            5 => Section::Probe(take(&mut data)),
            6 => Section::Echo(take(&mut data), take(&mut data)),
            7 | 8 => {
                take::<Duration>(&mut data);
                Section::ShortcutTiming
            }
            tag => panic!("unexpected timing header {tag}"),
        };
        assert!(data.is_empty());
        return vec![section];
    }

    let mut sections = Vec::new();
    let mut total = 0;
    while !data.is_empty() {
        let tag = take::<u8>(&mut data);
        let round = matches!(tag, 2 | 4).then(|| take(&mut data));
        let serial = take(&mut data);
        let start = take(&mut data);
        let kind = match tag {
            0 => Kind::Primary(take(&mut data)),
            1 => Kind::Copy,
            2 => Kind::Trial(round.unwrap()),
            3 | 4 => {
                sections.push(Section::Have {
                    round,
                    serial,
                    until: start,
                });
                continue;
            }
            _ => panic!("unknown distribution section {tag}"),
        };
        let count = u32::from(take::<u8>(&mut data));
        total += count;
        assert!(count > 0 && total <= 128);
        let before = data;
        for _ in 0..count {
            frame(&mut data);
        }
        let frames = &before[..before.len() - data.len()];
        sections.push(Section::Run {
            kind,
            serial,
            start,
            count,
            frames,
        });
    }
    assert!((1..=128).contains(&sections.len()));
    sections
}
