//! Datagram framing and predecessor-relative records. No application or transport types here.
use crate::{ClientId, Input, Tick};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, time::Duration};

pub const WINDOW: u32 = 128;
pub const MAX_DECODED: usize = 8 * 1024 * 1024;

#[derive(Serialize, Deserialize)]
pub enum Header {
    Inputs {
        start: Tick,
        ack: Tick,
    },
    Ack(Tick),
    Ping {
        sent: Duration,
        tick: Tick,
    },
    Pong {
        sent: Duration,
        tick: Tick,
        remote: Tick,
    },
    Checksum {
        tick: Tick,
        value: u128,
    },
    Departure {
        client: ClientId,
        until: Tick,
    },
}

impl Header {
    pub fn bytes(&self) -> Vec<u8> {
        postcard::to_allocvec(self).expect("only integer fields in header")
    }
}

pub fn encode(base: &[u8], input: &[u8]) -> Vec<u8> {
    let mut delta = input.to_vec();
    for (dst, src) in delta.iter_mut().zip(base) {
        *dst ^= *src;
    }
    bitfield_rle::encode(delta)
}

// Duplicate records have no retained predecessor. Check their entire RLE
// structure without expanding them; only new records need Postcard decoding.
fn runs(mut data: &[u8], limit: usize, mut output: Option<&mut Vec<u8>>) -> Option<usize> {
    if data.is_empty() {
        return None;
    }

    let mut total = 0;
    while !data.is_empty() {
        let (tag, rest) = postcard::take_from_bytes::<u32>(data).ok()?;
        let repeated = tag & 1 != 0;
        let len = (tag >> if repeated { 2 } else { 1 }) as usize;
        data = rest;

        // The encoder writes one empty literal for a zero-byte input.
        if len == 0 && !(tag == 0 && data.is_empty() && total == 0) {
            return None;
        }
        if len > limit - total {
            return None;
        }
        total += len;

        if repeated {
            if let Some(buf) = output.as_deref_mut() {
                buf.resize(total, if tag & 2 != 0 { 255 } else { 0 });
            }
        } else {
            let (literal, rest) = data.split_at_checked(len)?;
            if let Some(buf) = output.as_deref_mut() {
                buf.extend_from_slice(literal);
            }
            data = rest;
        }
    }
    Some(total)
}

fn decode(base: &[u8], data: &[u8], limit: usize) -> Option<Vec<u8>> {
    let mut buf = Vec::new();
    runs(data, limit, Some(&mut buf))?;
    for (dst, src) in buf.iter_mut().zip(base) {
        *dst ^= *src;
    }
    Some(buf)
}

#[derive(Debug)]
pub(super) struct InputTooLarge;

#[derive(Debug, Clone, Copy)]
pub(super) enum EncodingError {
    InputSerializationFailed,
    InputTooLarge,
}

pub struct Record {
    bytes: Vec<u8>,
    decoded_len: usize,
}

impl Record {
    pub fn new(tick: Tick, base: &[u8], input: &[u8], max: usize) -> Result<Self, InputTooLarge> {
        if input.len() > MAX_DECODED {
            return Err(InputTooLarge);
        }

        let encoded = encode(base, input);
        let mut bytes = postcard::to_allocvec(&(encoded.len() as u32)).unwrap();

        // A later resend may start with this record and carry a larger ACK.
        let header = Header::Inputs {
            start: tick,
            ack: Tick(u32::MAX),
        }
        .bytes();
        if header.len() + bytes.len() + encoded.len() > max {
            return Err(InputTooLarge);
        }

        bytes.extend_from_slice(&encoded);

        Ok(Self {
            bytes,
            decoded_len: input.len(),
        })
    }
}

/// One copy of the stream, regardless of the recipient count. The map is contiguous.
#[derive(Default)]
pub struct Output {
    pub records: BTreeMap<Tick, Record>,
    pub base: Vec<u8>,
    pub until: Tick,
}

impl Output {
    pub fn append(&mut self, values: &[(Tick, impl Serialize)], max: usize) -> Result<(), EncodingError> {
        let mut last = None;
        let mut additions = Vec::with_capacity(values.len());
        for (tick, value) in values {
            let bytes = postcard::to_allocvec(value).map_err(|_| EncodingError::InputSerializationFailed)?;
            let record = Record::new(*tick, last.as_deref().unwrap_or(&self.base), &bytes, max).map_err(|InputTooLarge| EncodingError::InputTooLarge)?;
            last = Some(bytes);
            additions.push((*tick, record));
        }

        if let Some(bytes) = last {
            self.base = bytes;
        }
        self.records.extend(additions);
        Ok(())
    }

    pub fn packets(
        &self,
        from: Tick,
        ack: Tick,
        target: usize,
        mut send: impl FnMut(Tick, Vec<u8>),
    ) {
        let mut packet = Vec::new();
        let mut expanded = 0;
        for (&start, record) in self.records.range(from..) {
            if !packet.is_empty()
                && (packet.len() + record.bytes.len() > target
                    || expanded + record.decoded_len > MAX_DECODED)
            {
                send(start, std::mem::take(&mut packet));
                expanded = 0;
            }
            if packet.is_empty() {
                packet = Header::Inputs { start, ack }.bytes();
            }
            packet.extend_from_slice(&record.bytes);
            expanded += record.decoded_len;
        }

        if !packet.is_empty() {
            send(self.until, packet);
        }
    }
}

struct Held {
    end: Tick,
    expanded: usize,
    data: Vec<u8>,
}

#[derive(Default)]
pub struct Receiver {
    pub until: Tick,
    base: Vec<u8>,
    pending: BTreeMap<Tick, Held>,
}

impl Receiver {
    /// Decode a packet into temporary storage. A malformed suffix must not accept
    /// a partial prefix, advance the reference or acknowledge our outgoing stream.
    pub fn accept<I: Input>(
        &mut self,
        start: Tick,
        mut data: &[u8],
        max_until: Tick,
    ) -> Option<Vec<(Tick, I)>> {
        let mut end = start;
        let packet = data;
        let mut expanded = 0;
        while !data.is_empty() {
            if end - start >= i64::from(WINDOW) {
                return None;
            }
            let (encoded, rest) = record(data)?;
            expanded += runs(encoded, MAX_DECODED - expanded, None)?;
            data = rest;
            end = end.checked_add(1).ok()?;
        }

        if start == end || end > max_until || end - self.until > i64::from(WINDOW) {
            return None;
        }
        if start > self.until {
            // Keep the whole datagram for atomic validation after the gap closes.
            // Each packet was already checked against max_bytes. The count cap
            // also bounds stored bytes to less than 8 MiB per peer.
            if self.pending.len() < WINDOW as usize {
                self.pending.insert(
                    start,
                    Held {
                        end,
                        expanded,
                        data: packet.to_vec(),
                    },
                );
            }
            return None;
        }

        let mut remaining = MAX_DECODED;
        let mut accepted = Vec::new();
        self.apply(start, packet, &mut remaining, &mut accepted)?;
        self.resume(remaining, &mut accepted);
        Some(accepted)
    }

    pub fn ready(&self) -> bool {
        self.pending
            .first_key_value()
            .is_some_and(|(&tick, _)| tick <= self.until)
    }

    pub fn resume<I: Input>(&mut self, mut remaining: usize, accepted: &mut Vec<(Tick, I)>) {
        let mut budget = i64::from(WINDOW);

        self.pending.retain(|_, held| held.end > self.until);

        while let Some((&tick, held)) = self.pending.first_key_value() {
            // Leave valid packets queued when this drive has exhausted its
            // budget. The next timer service continues without waiting for loss.
            let count = held.end - tick;
            if tick > self.until || count > budget || held.expanded > remaining {
                break;
            }
            budget -= count;

            let (_, held) = self.pending.pop_first().unwrap();
            if self
                .apply(tick, &held.data, &mut remaining, accepted)
                .is_none()
            {
                break;
            }

            self.pending.retain(|_, held| held.end > self.until);
        }
    }

    fn apply<I: Input>(
        &mut self,
        mut tick: Tick,
        mut data: &[u8],
        remaining: &mut usize,
        accepted: &mut Vec<(Tick, I)>,
    ) -> Option<()> {
        let mut decoded = Vec::new();

        let mut last = None;
        while !data.is_empty() {
            let (encoded, rest) = record(data)?;
            data = rest;
            if tick >= self.until {
                let bytes = decode(last.as_deref().unwrap_or(&self.base), encoded, *remaining)?;
                *remaining -= bytes.len();
                let (value, []) = postcard::take_from_bytes::<I>(&bytes).ok()? else {
                    return None;
                };
                decoded.push((tick, value));
                last = Some(bytes);
            }
            tick = tick.checked_add(1).ok()?;
        }

        if let Some(bytes) = last {
            self.base = bytes;
            self.until = tick;
            accepted.extend(decoded);
        }
        Some(())
    }
}

fn record(data: &[u8]) -> Option<(&[u8], &[u8])> {
    let (len, rest) = postcard::take_from_bytes::<u32>(data).ok()?;
    rest.split_at_checked(len as usize)
}

#[cfg(test)]
mod tests {
    use super::*;
    use hegel::{TestCase, generators as gs};

    #[hegel::test]
    fn unequal_predecessors(tc: TestCase) {
        let bytes = || gs::vecs(gs::integers::<u8>()).max_size(1024);
        let base = tc.draw(bytes());
        let sample = tc.draw(bytes());

        let encoded = encode(&base, &sample);

        assert_eq!(decode(&base, &encoded, sample.len()), Some(sample.clone()));
        if !sample.is_empty() {
            assert_eq!(decode(&base, &encoded, sample.len() - 1), None);
        }
    }

    #[hegel::test]
    fn arbitrary_runs_cannot_escape_the_limit(tc: TestCase) {
        let bytes = tc.draw(gs::vecs(gs::integers::<u8>()).max_size(512));
        let limit = tc.draw(gs::integers::<u16>()) as usize;
        if let Some(plain) = decode(&[], &bytes, limit) {
            assert!(plain.len() <= limit);

            // Only call the external expander on a checked, bounded stream.
            assert_eq!(bitfield_rle::decode(&bytes).unwrap(), plain);
        }
    }

    #[test]
    fn large_records_and_32_bit_lengths() {
        let data = vec![255; 100_000];

        let encoded = encode(&[], &data);

        assert_eq!(decode(&[], &encoded, MAX_DECODED), Some(data));
        for bytes in [
            &[0xfe, 0xff, 0xff, 0xff, 0x0f][..],
            &[0x80],
            &[2],
            &[0, 0],
            &[1],
            &[],
        ] {
            assert!(decode(&[], bytes, MAX_DECODED).is_none());
        }
    }

    #[hegel::test]
    fn exact_record_size_includes_only_required_framing(tc: TestCase) {
        let start = Tick(tc.draw(gs::integers::<u32>()));
        let size = tc.draw(gs::integers::<u16>()) as usize;
        let bytes = vec![3; size];
        let body = encode(&[], &bytes);
        let framed = postcard::to_allocvec(&body).unwrap().len();
        let header = Header::Inputs {
            start,
            ack: Tick(u32::MAX),
        }
        .bytes();
        let required = header.len() + framed;

        assert_eq!(
            Record::new(start, &[], &bytes, required)
                .unwrap()
                .bytes
                .len(),
            framed
        );
        assert!(matches!(
            Record::new(start, &[], &bytes, required - 1),
            Err(InputTooLarge)
        ));
    }

    #[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
    struct Empty;

    impl Input for Empty {
        fn predict(&self) -> Self {
            Self
        }

        fn pad(&self) -> Self {
            Self
        }

        fn can_skip(&self, _: &Self) -> bool {
            true
        }
    }

    #[hegel::test]
    fn covered_overlapping_windows_are_evicted(tc: TestCase) {
        let width = tc.draw(gs::integers::<u32>().min_value(1).max_value(WINDOW));

        let mut rx = Receiver::default();
        let bytes = Record::new(Tick(0), &[], &[], 64).unwrap().bytes;
        let all = bytes.repeat(width as usize);
        let end = Tick(width);

        for start in 1..width {
            assert_eq!(
                rx.accept::<Empty>(Tick(start), &all[start as usize * bytes.len()..], end),
                None
            );
        }
        let received = rx.accept::<Empty>(Tick(0), &all, end).unwrap();

        assert_eq!(
            received,
            (0..width).map(|n| (Tick(n), Empty)).collect::<Vec<_>>()
        );
        assert!(rx.pending.is_empty());
    }

    #[test]
    fn scale_and_exact_expansion_limit() {
        let bytes = vec![255; MAX_DECODED];
        let record = Record::new(Tick(0), &[], &bytes, 64).unwrap();
        let (encoded, []) = super::record(&record.bytes).unwrap() else {
            unreachable!()
        };

        assert_eq!(decode(&[], encoded, MAX_DECODED), Some(bytes.clone()));
        assert!(decode(&[], encoded, MAX_DECODED - 1).is_none());
        assert!(matches!(
            Record::new(Tick(0), &[], &vec![0; MAX_DECODED + 1], 64),
            Err(InputTooLarge)
        ));
    }
}
