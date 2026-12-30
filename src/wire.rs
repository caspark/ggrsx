//! A gameplay packet can carry consecutive runs from several streams. Each
//! stream uses the exact previous tick's bytes as its basis, or an empty
//! string for its first transmitted input. Both paths share that decoder.

use crate::{
    ClientId, Input, SessionFailure, Tick,
    admission::{Marker, Period},
};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, sync::Arc, time::Duration};

// At most 127 predicted ticks, 127 delayed ticks and one stalled sample
// beyond the other machine's accepted prefix. Both directions can lag.
pub const LEAD: u32 = 127 + 127 + 1;
pub const HISTORY: u32 = 2 * LEAD;
pub const PACKET_RECORDS: u32 = 128;

// A reliable recovery message carries the original compressed record and
// identifies its source and tick. Leave room even for maximal IDs.
pub const MAX_RECORD: usize = 65535 - (1 + 20 + 5);
// Distribution escape and generation, section kind and original stream
// serial, record count. Add the actual start tick and either a reverse ACK
// (five bytes) or trial number (ten). An unbound learner has no upload.
const RUN_HEADER: usize = 1 + 10 + 1 + 10 + 1;
// Marker escape, stable ID, serial and two single-byte offsets.
const MARKER: usize = 23;
pub const MAX_DECODED: usize = 8 * 1024 * 1024;

#[derive(Serialize, Deserialize)]
pub enum Header {
    /// `start` identifies the first input in this packet. In the opposite
    /// direction, `ack` tells the other client we have all inputs before it.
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
    Trial(u64),
    Probe,
    Echo,
    ShortcutPing(Duration),
    ShortcutPong(Duration),
}

impl Header {
    pub fn bytes(&self, generation: u64, trial: Option<u64>) -> Vec<u8> {
        if let Some(round) = trial {
            postcard::to_allocvec(&(generation, Header::Trial(round), self)).unwrap()
        } else {
            postcard::to_allocvec(&(generation, self)).unwrap()
        }
    }
}

pub fn encode(base: &[u8], input: &[u8]) -> Vec<u8> {
    let mut delta = input.to_vec();
    for (dst, src) in delta.iter_mut().zip(base) {
        *dst ^= *src;
    }
    bitfield_rle::encode(delta)
}

// The receiver may have discarded the input that a duplicate was encoded
// against. It can still check each run of compressed bytes and the total size
// without reconstructing the original input.
fn runs(mut data: &[u8], limit: usize, mut output: Option<&mut Vec<u8>>) -> Option<usize> {
    if data.is_empty() {
        return None;
    }

    let mut total = 0;
    while !data.is_empty() {
        let (tag, rest) = postcard::take_from_bytes::<u32>(data).ok()?;
        // A low bit of zero means the bytes follow the tag. Otherwise the next
        // bit selects a run of zeros or 255s. The remaining bits give its length.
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

/// The sender stores one compressed input per tick. Its original length lets
/// us limit how much memory the receiver needs for a whole packet.
#[derive(Debug)]
pub struct Record {
    pub bytes: Vec<u8>,
    pub(crate) decoded_len: usize,
    pub marker: Option<Marker>,
    pub raw: Option<Vec<u8>>,
}

impl Record {
    pub fn new(
        tick: Tick,
        base: &[u8],
        input: &[u8],
        max: usize,
        joining: bool,
        marker: Option<Marker>,
    ) -> Result<Self, InputTooLarge> {
        if input.len() > MAX_DECODED {
            return Err(InputTooLarge);
        }

        let encoded = encode(base, input);
        let mut bytes = postcard::to_allocvec(&(encoded.len() as u32)).unwrap();

        // On a retry this input may be first in the packet, and the tick
        // we acknowledge in the other direction may need more bytes.
        let start_len = postcard::to_slice(&tick, &mut [0; 5]).unwrap().len();
        let header = RUN_HEADER + start_len + if joining { 10 } else { 5 };
        let reserve = if joining { MARKER } else { 0 };
        if header + reserve + bytes.len() + encoded.len() > max
            || bytes.len() + encoded.len() + if joining { MARKER } else { 0 } > MAX_RECORD
        {
            return Err(InputTooLarge);
        }

        if let Some(marker) = marker {
            // An encoded delta is never empty, even for a zero-byte input.
            bytes = postcard::to_allocvec(&(0u8, marker, encoded.len() as u32)).unwrap();
        }
        bytes.extend_from_slice(&encoded);

        Ok(Self {
            marker,
            raw: None,
            bytes,
            decoded_len: input.len(),
        })
    }
}

/// The last serialized input survives even when every peer has caught up.
#[derive(Default)]
pub struct Encoder {
    base: Vec<u8>,
}

impl Encoder {
    pub fn prepare(
        &mut self,
        values: &[(Tick, impl Serialize)],
        max: usize,
        joining: bool,
        archive: bool,
        mut marker: Option<Marker>,
    ) -> Result<Vec<Record>, SessionFailure> {
        let mut last = None;
        let mut records = Vec::with_capacity(values.len());
        for (tick, value) in values {
            let bytes = postcard::to_allocvec(value)
                .map_err(|_| SessionFailure::InputSerializationFailed)?;
            let mut record = Record::new(
                *tick,
                last.as_deref().unwrap_or(&self.base),
                &bytes,
                max,
                joining,
                marker.take(),
            )
            .map_err(|InputTooLarge| SessionFailure::InputTooLarge)?;
            if archive {
                record.raw = Some(bytes.clone());
            }
            last = Some(bytes);
            records.push(record);
        }

        if let Some(bytes) = last {
            self.base = bytes;
        }
        Ok(records)
    }
}

/// All live recipients share a single retransmission history.
#[derive(Default)]
pub struct Output {
    pub records: BTreeMap<Tick, Record>,
    pub until: Tick,
}

/// A packet's fresh runs share one budget. Only spare capacity may be
/// spent decoding previously held runs, even if several streams unblock.
pub(crate) struct Budget {
    records: i64,
    expanded: usize,
}

impl Default for Budget {
    fn default() -> Self {
        Self {
            records: i64::from(PACKET_RECORDS),
            expanded: MAX_DECODED,
        }
    }
}

impl Budget {
    pub(crate) fn reserve(&mut self, count: i64, expanded: usize) -> bool {
        if count <= 0 || count > self.records || expanded > self.expanded {
            return false;
        }
        self.records -= count;
        self.expanded -= expanded;
        true
    }
}

/// The frames have been checked and charged, but not deserialized. We do
/// this for the whole datagram before advancing even the first stream.
pub(crate) struct Run<'a> {
    pub start: Tick,
    end: Tick,
    expanded: usize,
    frames: &'a [u8],
}

impl<'a> Run<'a> {
    pub(crate) fn read(
        start: Tick,
        packet: &'a [u8],
        count: Option<u8>,
        authority: Option<ClientId>,
        budget: &mut Budget,
    ) -> Option<(Self, &'a [u8])> {
        let mut end = start;
        let mut expanded = 0;
        let mut data = packet;
        while !data.is_empty() && count.is_none_or(|n| end - start < i64::from(n)) {
            let (marker, encoded, rest) = record(data)?;
            if let Some(marker) = marker {
                if authority? == marker.key.id {
                    return None;
                }
                marker.period(end)?;
            }
            if data.len() - rest.len() > MAX_RECORD {
                return None;
            }
            let size = runs(encoded, budget.expanded, None)?;
            if !budget.reserve(1, size) {
                return None;
            }
            expanded += size;
            data = rest;
            end = end.checked_add(1).ok()?;
        }
        if end == start || count.is_some_and(|n| end - start != i64::from(n)) {
            return None;
        }
        let frames = &packet[..packet.len() - data.len()];
        Some((
            Self {
                start,
                end,
                expanded,
                frames,
            },
            data,
        ))
    }
}

/// A relay borrows the donor frame, including its original length prefix.
/// Count expansion without allocating or deserializing another game input.
pub(crate) fn frame_expansion(frame: &[u8]) -> Option<usize> {
    let (_, encoded, []) = record(frame)? else {
        return None;
    };
    runs(encoded, MAX_DECODED, None)
}

/// Only live guest copies contribute to the receiver's path measurements.
#[derive(Clone, Copy)]
pub(crate) enum Path {
    Shortcut,
    Relay,
}

/// We have checked the packet's structure, but a missing earlier input
/// prevents us from reconstructing its contents yet.
struct Held {
    path: Option<Path>,
    // This packet can unlock another local sample. Its receipt must take
    // effect before the decoded inputs become available to rollback.
    ack: Tick,
    /// This counts the bytes needed to expand every input in the packet.
    expanded: usize,
    /// We keep the compressed inputs together without the packet header.
    data: Vec<u8>,
}

/// Each peer sends us its own sequence of inputs. We can acknowledge only
/// consecutive inputs, even if packets for later ticks have already arrived.
#[derive(Default)]
pub struct Receiver {
    pub shortcut_inputs: u64,
    pub relayed_inputs: u64,
    /// We still need this tick, so a packet starting later has to wait.
    pub until: Tick,
    /// We decode the next input using the previous tick’s bytes, starting with an
    /// empty byte string at tick zero.
    pub base: Vec<u8>,
    /// A direct packet can arrive before the last historical delta has
    /// supplied the exact predecessor. Hold even a gap-free packet then.
    pub awaiting_basis: bool,
    pub authority: Option<ClientId>,
    pub capture: bool,
    /// The authority serves trial readers as well as live repair donors.
    pub relay: bool,
    pub exact: Vec<(Tick, Vec<u8>)>,
    /// Retries can start at the same tick and cover different ranges. Keep
    /// the range with each receipt so one cannot overwrite another.
    pending: BTreeMap<(Tick, Tick), Held>,
    /// A lagging survivor can decode these deltas from its own last accepted input.
    pub recent: BTreeMap<Tick, Arc<[u8]>>,
}

impl Receiver {
    pub(crate) fn held_runs(&self) -> usize {
        self.pending.len()
    }

    #[cfg(test)]
    pub(crate) fn has_pending(&self, start: Tick) -> bool {
        self.pending.keys().any(|&(tick, _)| tick == start)
    }

    /// Check all new inputs before accepting any of them. If the last one is
    /// malformed, the sender must still retry from the first missing tick.
    /// The caller must also ignore the packet's receipt for our own inputs.
    pub fn accept<I: Input>(
        &mut self,
        start: Tick,
        data: &[u8],
        max_until: Tick,
        ack: Tick,
        acked: &mut Tick,
    ) -> Option<Vec<I>> {
        let mut budget = Budget::default();
        let (run, _) = Run::read(start, data, None, self.authority, &mut budget)?;
        self.accept_run(run, None, max_until, ack, acked, &mut budget)
    }

    pub(crate) fn accept_run<I: Input>(
        &mut self,
        run: Run<'_>,
        path: Option<Path>,
        max_until: Tick,
        ack: Tick,
        acked: &mut Tick,
        budget: &mut Budget,
    ) -> Option<Vec<I>> {
        let Run {
            start,
            end,
            expanded,
            frames: packet,
        } = run;
        if end > max_until || end - self.until > i64::from(HISTORY) {
            return None;
        }
        if self.awaiting_basis || start > self.until {
            // Hold at most 128 packets of at most 65,535 bytes each. Even a
            // peer that never fills the gap uses less than 8 MiB for the bytes.
            if let Some(held) = self.pending.get_mut(&(start, end)) {
                if held.data == packet {
                    held.ack = held.ack.max(ack);
                }
            } else if self.pending.len() < PACKET_RECORDS as usize {
                self.pending.insert(
                    (start, end),
                    Held {
                        path,
                        ack,
                        expanded,
                        data: packet.to_vec(),
                    },
                );
            }
            return None;
        }

        let mut accepted = Vec::new();
        let mut remaining = expanded;
        self.apply(start, packet, path, &mut remaining, &mut accepted)?;
        *acked = (*acked).max(ack);
        self.resume_with(budget, &mut accepted, acked);
        Some(accepted)
    }

    /// A departing peer can no longer supply missing predecessors.
    pub fn seal(&mut self) {
        self.pending.clear();
    }

    pub fn ready(&self) -> bool {
        !self.awaiting_basis
            && self
                .pending
                .first_key_value()
                .is_some_and(|(&(tick, _), _)| tick <= self.until)
    }

    pub fn resume<I: Input>(
        &mut self,
        remaining: usize,
        budget: i64,
        accepted: &mut Vec<I>,
        acked: &mut Tick,
    ) {
        self.resume_with(
            &mut Budget {
                records: budget,
                expanded: remaining,
            },
            accepted,
            acked,
        );
    }

    fn resume_with<I: Input>(
        &mut self,
        budget: &mut Budget,
        accepted: &mut Vec<I>,
        acked: &mut Tick,
    ) {
        while let Some((&(tick, end), held)) = self.pending.first_key_value() {
            // A timer will resume decoding when this datagram's budget runs out.
            if tick > self.until || !budget.reserve(end - tick, held.expanded) {
                break;
            }
            let mut remaining = held.expanded;
            let (_, held) = self.pending.pop_first().unwrap();
            // Another packet may have supplied part or all of this packet.
            // Its receipt still counts if the covered records match too.
            let mut suffix = held.data.as_slice();
            let first = self.until.min(end);
            if !tick.ticks_until(first).all(|t| {
                let Some(record) = self.recent.get(&t) else {
                    return false;
                };
                let Some(rest) = suffix.strip_prefix(record.as_ref()) else {
                    return false;
                };
                suffix = rest;
                true
            }) {
                continue;
            }

            if self
                .apply(first, suffix, held.path, &mut remaining, accepted)
                .is_none()
            {
                break;
            }

            *acked = (*acked).max(held.ack);
        }
    }

    /// Ordered recovery messages each carry exactly one framed record.
    pub fn repair<I: Input>(
        &mut self,
        sender: ClientId,
        tick: Tick,
        data: &[u8],
        final_end: Option<Tick>,
    ) -> Result<I, SessionFailure> {
        let invalid = SessionFailure::InvalidControl(sender);
        let Some((None, encoded, [])) = record(data) else {
            return Err(invalid);
        };
        if data.len() > MAX_RECORD || tick != self.until {
            return Err(invalid);
        }

        let next = tick.checked_add(1).map_err(|_| invalid)?;
        let (value, bytes) = decode_input(&self.base, encoded, MAX_DECODED).ok_or(invalid)?;
        // Only a valid next input contradicts the announced end. Check before
        // moving the decoder or retaining a record for another survivor.
        if final_end.is_some_and(|end| tick >= end) {
            return Err(SessionFailure::InconsistentRecovery);
        }

        if self.capture {
            self.exact.push((tick, bytes.clone()));
        }
        self.remember(next, bytes, [(tick, Arc::from(data))]);
        Ok(value)
    }

    fn apply<I: Input>(
        &mut self,
        mut tick: Tick,
        mut data: &[u8],
        path: Option<Path>,
        remaining: &mut usize,
        accepted: &mut Vec<I>,
    ) -> Option<()> {
        let mut decoded = Vec::new();
        let mut records = Vec::new();
        let mut exact = Vec::new();

        let mut last = None;
        while !data.is_empty() {
            let (_, encoded, rest) = record(data)?;
            let size = data.len() - rest.len();
            if size > MAX_RECORD {
                return None;
            }
            // A shortcut and a relay can overlap. Don't apply tick n+1's
            // delta against a conflicting copy of tick n.
            if tick < self.until {
                if self
                    .recent
                    .get(&tick)
                    .is_some_and(|frame| frame.as_ref() != &data[..size])
                {
                    return None;
                }
            } else {
                records.push((tick, Arc::from(&data[..size])));
                let (value, bytes) =
                    decode_input(last.as_deref().unwrap_or(&self.base), encoded, *remaining)?;
                *remaining -= bytes.len();
                decoded.push(value);
                if self.capture {
                    exact.push((tick, bytes.clone()));
                }
                last = Some(bytes);
            }
            data = rest;
            tick = tick.checked_add(1).ok()?;
        }

        if let Some(bytes) = last {
            self.exact.extend(exact);
            self.remember(tick, bytes, records);
            match path {
                Some(Path::Shortcut) => self.shortcut_inputs += decoded.len() as u64,
                Some(Path::Relay) => self.relayed_inputs += decoded.len() as u64,
                None => {}
            }
            accepted.extend(decoded);
        }
        Some(())
    }

    fn remember(
        &mut self,
        until: Tick,
        base: Vec<u8>,
        records: impl IntoIterator<Item = (Tick, Arc<[u8]>)>,
    ) {
        self.base = base;
        self.until = until;
        self.recent.extend(records);
        let retained = if self.relay { HISTORY + LEAD } else { HISTORY };
        while self.recent.len() > retained as usize {
            self.recent.pop_first();
        }
    }
}

fn decode_input<I: Input>(base: &[u8], encoded: &[u8], limit: usize) -> Option<(I, Vec<u8>)> {
    let bytes = decode(base, encoded, limit)?;
    let (value, []) = postcard::take_from_bytes::<I>(&bytes).ok()? else {
        return None;
    };
    Some((value, bytes))
}

type Frame<'a> = (Option<Marker>, &'a [u8], &'a [u8]);

fn record(data: &[u8]) -> Option<Frame<'_>> {
    let (len, rest) = postcard::take_from_bytes::<u32>(data).ok()?;
    let (marker, len, rest) = if len == 0 {
        let ((marker, len), rest) = postcard::take_from_bytes::<(Marker, u32)>(rest).ok()?;
        (Some(marker), len, rest)
    } else {
        (None, len, rest)
    };
    let (encoded, rest) = rest.split_at_checked(len as usize)?;
    Some((marker, encoded, rest))
}

pub fn decision(tick: Tick, data: &[u8]) -> Option<Period> {
    record(data)?.0?.period(tick)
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

            // The reference decoder does not limit allocations, so compare
            // results only after our decoder has checked the expanded size.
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
        // Encode an independent worst-case one-frame Primary envelope.
        let header =
            postcard::to_allocvec(&(0u8, u64::MAX, 0u8, u64::MAX, start, Tick(u32::MAX), 1u8))
                .unwrap();
        let required = header.len() + framed;

        if framed > MAX_RECORD {
            assert!(matches!(
                Record::new(start, &[], &bytes, required, false, None),
                Err(InputTooLarge)
            ));
            return;
        }
        assert_eq!(
            Record::new(start, &[], &bytes, required, false, None)
                .unwrap()
                .bytes
                .len(),
            framed
        );
        assert!(matches!(
            Record::new(start, &[], &bytes, required - 1, false, None),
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

    #[test]
    fn another_stream_can_use_the_spare_room_before_a_held_run_resumes() {
        let frame = Record::new(Tick(0), &[], &[], 64, false, None)
            .unwrap()
            .bytes;
        let mut rx = Receiver::default();
        let mut acked = Tick::ZERO;
        let mut budget = Budget::default();
        let (held, _) = Run::read(Tick(1), &frame, Some(1), None, &mut budget).unwrap();
        assert_eq!(
            rx.accept_run::<Empty>(
                held,
                Some(Path::Relay),
                Tick(2),
                Tick(1),
                &mut acked,
                &mut budget
            ),
            None
        );

        let mut budget = Budget::default();
        let (first, _) = Run::read(Tick(0), &frame, Some(1), None, &mut budget).unwrap();
        let other = frame.repeat(127);
        Run::read(Tick(0), &other, Some(127), None, &mut budget).unwrap();
        assert_eq!(
            rx.accept_run::<Empty>(
                first,
                Some(Path::Shortcut),
                Tick(2),
                Tick(0),
                &mut acked,
                &mut budget
            ),
            Some(vec![Empty])
        );
        assert_eq!((rx.until, acked), (Tick(1), Tick(0)));
        assert_eq!((rx.shortcut_inputs, rx.relayed_inputs), (1, 0));
        assert!(rx.ready());

        let mut later = Vec::new();
        rx.resume::<Empty>(
            MAX_DECODED,
            i64::from(PACKET_RECORDS),
            &mut later,
            &mut acked,
        );
        assert_eq!(later, [Empty]);
        assert_eq!((rx.until, acked), (Tick(2), Tick(1)));
        assert_eq!((rx.shortcut_inputs, rx.relayed_inputs), (1, 1));
        assert!(!rx.ready());
    }

    #[hegel::test]
    fn covered_overlapping_windows_are_evicted(tc: TestCase) {
        let width = tc.draw(gs::integers::<u32>().min_value(1).max_value(PACKET_RECORDS));

        let mut rx = Receiver::default();
        let bytes = Record::new(Tick(0), &[], &[], 64, false, None)
            .unwrap()
            .bytes;
        let all = bytes.repeat(width as usize);
        let end = Tick(width);

        for start in 1..width {
            assert_eq!(
                rx.accept::<Empty>(
                    Tick(start),
                    &all[start as usize * bytes.len()..],
                    end,
                    Tick::ZERO,
                    &mut Tick::default()
                ),
                None
            );
        }
        let received = rx
            .accept::<Empty>(Tick(0), &all, end, Tick::ZERO, &mut Tick::default())
            .unwrap();

        assert_eq!(received, vec![Empty; width as usize]);
        while rx.ready() {
            let mut more = Vec::new();
            rx.resume::<Empty>(
                MAX_DECODED,
                i64::from(PACKET_RECORDS),
                &mut more,
                &mut Tick::default(),
            );
            assert!(more.is_empty());
        }
        assert!(rx.pending.is_empty());
    }

    #[hegel::test]
    fn a_marker_fits_at_the_reserved_limit_and_cannot_be_sent_by_a_guest(tc: TestCase) {
        use crate::{admission::Key, tests::Byte};
        let tick = Tick(tc.draw(gs::integers::<u32>()));
        let marker = Marker {
            key: Key {
                id: ClientId(tc.draw(gs::integers::<u64>())),
                serial: tc.draw(gs::integers::<u64>()),
            },
            lead: tc.draw(gs::integers::<u8>()),
            prefix: tc.draw(gs::integers::<u8>()),
        };
        let plain = tc.draw(gs::integers::<u8>());
        let frame = Record::new(tick, &[], &[plain], 64, true, Some(marker)).unwrap();
        // Trial carries a round in place of the primary reverse receipt.
        let header =
            postcard::to_allocvec(&(0u8, u64::MAX, 2u8, u64::MAX, u64::MAX, tick, 1u8)).unwrap();
        assert!(header.len() + frame.bytes.len() <= 64);
        let mut guest = Receiver {
            until: tick,
            ..Receiver::default()
        };
        let mut receipt = Tick(0);
        assert_eq!(
            guest.accept::<Byte>(tick, &frame.bytes, Tick(u32::MAX), Tick(1), &mut receipt),
            None
        );
        assert_eq!((guest.until, receipt), (tick, Tick(0)));

        let mut authority = Receiver {
            authority: Some(ClientId(marker.key.id.0 ^ 1)),
            until: tick,
            ..Receiver::default()
        };
        let answer =
            authority.accept::<Byte>(tick, &frame.bytes, Tick(u32::MAX), Tick(1), &mut receipt);
        let span = u32::from(marker.lead) + u32::from(marker.prefix);
        if marker.key.serial == 0
            || marker.prefix > 127
            || span > 255
            || tick.0.checked_add(span.max(1)).is_none()
        {
            assert_eq!(answer, None);
            assert_eq!((authority.until, receipt), (tick, Tick(0)));
        } else {
            assert_eq!(answer, Some(vec![Byte(plain)]));
            assert_eq!((authority.until, receipt), (Tick(tick.0 + 1), Tick(1)));
            let period = decision(tick, &authority.recent[&tick]).unwrap();
            assert_eq!(period.key, marker.key);
            assert_eq!(period.join, Tick(tick.0 + u32::from(marker.lead)));
            assert_eq!(period.first, Tick(tick.0 + span));
        }
    }

    #[test]
    fn scale_and_exact_expansion_limit() {
        let bytes = vec![255; MAX_DECODED];
        let record = Record::new(Tick(0), &[], &bytes, 64, false, None).unwrap();
        let (None, encoded, []) = super::record(&record.bytes).unwrap() else {
            unreachable!()
        };

        assert_eq!(decode(&[], encoded, MAX_DECODED), Some(bytes.clone()));
        assert!(decode(&[], encoded, MAX_DECODED - 1).is_none());
        assert!(matches!(
            Record::new(Tick(0), &[], &vec![0; MAX_DECODED + 1], 64, false, None),
            Err(InputTooLarge)
        ));
    }
}

#[cfg(test)]
mod overlap_check {
    use super::*;
    use crate::tests::Byte;

    fn frames(values: &[u8]) -> Vec<u8> {
        values
            .iter()
            .enumerate()
            .flat_map(|(i, &value)| {
                let base = if i == 0 { &[][..] } else { &values[i - 1..i] };
                Record::new(Tick(i as u32), base, &[value], 64, false, None)
                    .unwrap()
                    .bytes
            })
            .collect()
    }

    #[test]
    fn different_redundant_frame_must_not_change_xor_basis() {
        let mut receiver = Receiver::default();
        let mut receipt = Tick::ZERO;
        let mut accept = |bytes: &[u8]| {
            receiver.accept::<Byte>(Tick::ZERO, bytes, Tick(2), Tick::ZERO, &mut receipt)
        };
        assert_eq!(accept(&frames(&[4])), Some(vec![Byte(4)]));
        // Different path repeats 0, but with 5 rather than the accepted 4.
        // Its delta for record 1 is (7 xor 5). Applying against 4 gives 6.
        assert_eq!(accept(&frames(&[5, 7])), None);
        assert_eq!(accept(&frames(&[4, 7])), Some(vec![Byte(7)]));
    }
}
