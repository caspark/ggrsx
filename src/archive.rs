//! A bounded log on the authority. A reader owns a cursor, never a pin on
//! the log. Every input keeps its original frame and its exact expanded
//! bytes: serializing an equivalent input can give a different XOR basis.

use crate::{
    JoinLimits, Tick,
    admission::{Key, Period},
    control::Message,
    wire::Receiver,
};
use std::{collections::BTreeMap, sync::Arc};

// Include stream keys, ticks and framing even for an empty game input.
pub(crate) const RECORD: usize = 32;
pub(crate) const INTERVAL: usize = 48;
const SUM: usize = 32;

// Limit the work from a single ordered delivery, even for tiny inputs.
pub(crate) const HISTORY_BYTES: usize = 2048;
pub(crate) const HISTORY_PARTS: usize = 32;

struct Entry {
    frame: Arc<[u8]>,
    raw: Vec<u8>,
}

impl Entry {
    fn charge(&self) -> usize {
        RECORD + self.frame.len() + self.raw.len()
    }
}

pub(crate) struct Archive {
    limits: JoinLimits,
    bytes: usize,
    oldest: Tick,
    records: BTreeMap<(Tick, Key), Entry>,
    periods: BTreeMap<Key, (Period, Option<Tick>)>,
    sums: BTreeMap<Tick, u128>,
}

impl Archive {
    pub fn new(limits: JoinLimits) -> Self {
        Self {
            limits,
            bytes: 0,
            oldest: Tick::ZERO,
            records: BTreeMap::new(),
            periods: BTreeMap::new(),
            sums: BTreeMap::new(),
        }
    }

    pub fn add(&mut self, period: Period) {
        self.periods.insert(period.key, (period, None));
        self.trim();
    }

    pub fn close(&mut self, key: Key, end: Tick) {
        if let Some((_, until)) = self.periods.get_mut(&key) {
            *until = Some(end);
        }
        self.trim();
    }

    pub fn checksum(&mut self, tick: Tick, value: u128) {
        if tick > self.oldest {
            self.sums.insert(tick, value);
            self.trim();
        }
    }

    pub fn capture(&mut self, key: Key, rx: &mut Receiver) {
        for (tick, raw) in rx.exact.drain(..) {
            self.record(key, tick, Arc::clone(&rx.recent[&tick]), raw);
        }
    }

    pub fn record(&mut self, key: Key, tick: Tick, frame: Arc<[u8]>, raw: Vec<u8>) {
        if tick < self.oldest {
            return;
        }
        let entry = Entry { frame, raw };
        self.bytes = self.bytes.saturating_add(entry.charge());
        self.records.insert((tick, key), entry);
        self.oldest = self.oldest.max(tick.history_start(self.limits.ticks - 1));
        self.trim();
    }

    fn fits(&self) -> bool {
        self.bytes
            .saturating_add(self.periods.len().saturating_mul(INTERVAL))
            .saturating_add(self.sums.len().saturating_mul(SUM))
            <= self.limits.bytes
    }

    fn trim(&mut self) {
        loop {
            while self
                .records
                .first_key_value()
                .is_some_and(|((t, _), _)| *t < self.oldest)
            {
                self.bytes -= self.records.pop_first().unwrap().1.charge();
            }
            while self
                .sums
                .first_key_value()
                .is_some_and(|(&t, _)| t <= self.oldest)
            {
                self.sums.pop_first();
            }
            self.periods
                .retain(|_, (_, end)| end.is_none_or(|e| e >= self.oldest));
            if self.fits() {
                break;
            }
            // The active roster is needed to rebuild coverage after a lapse.
            // If even that won't fit, no reader can start.
            let oldest = self
                .records
                .first_key_value()
                .map(|((t, _), _)| *t)
                .into_iter()
                .chain(self.periods.values().filter_map(|(_, end)| *end))
                .chain(
                    self.sums
                        .first_key_value()
                        .and_then(|(t, _)| t.checked_sub(1)),
                )
                .min();
            let Some(next) = oldest.and_then(|t| t.checked_add(1).ok()) else {
                break;
            };
            self.oldest = next;
        }
    }

    fn basis(&self, p: Period, seed: Tick) -> Option<&[u8]> {
        if p.first >= seed {
            return Some(&[]);
        }
        Some(&self.records.get(&(seed.checked_sub(1)?, p.key))?.raw)
    }

    pub fn start(&self, seed: Tick) -> Option<Cursor> {
        if seed < self.oldest || !self.fits() {
            return None;
        }
        let mut pending = Vec::new();
        for &(period, end) in self.periods.values().rev() {
            if period.announced.is_none_or(|t| t < seed) && end.is_none_or(|e| e >= seed) {
                self.basis(period, seed)?;
                pending.push(period);
            }
        }
        Some(Cursor {
            until: seed,
            seed: pending,
            offset: 0,
            seeded: false,
            pending: Vec::new(),
            retired: Vec::new(),
        })
    }

    pub fn retired(&self, cut: Tick) -> Option<Vec<(Period, Tick)>> {
        if cut < self.oldest || !self.fits() {
            return None;
        }
        Some(
            self.periods
                .values()
                .filter_map(|&(p, end)| Some((p, end.filter(|e| *e >= cut)?)))
                .collect(),
        )
    }
}

/// At most one partially sent tick. A reliable message never splits an
/// input record. Decoder state, which can exceed 64 KiB, travels in chunks.
pub(crate) struct Cursor {
    pub until: Tick,
    seed: Vec<Period>,
    offset: usize,
    pub seeded: bool,
    pending: Vec<Message>,
    pub retired: Vec<(Period, Tick)>,
}

impl Cursor {
    pub fn reset(&mut self) {
        self.retired.clear();
        self.offset = 0;
    }

    pub fn idle(&self) -> bool {
        self.seeded && self.pending.is_empty() && self.retired.is_empty()
    }

    pub fn next(
        &mut self,
        archive: &Archive,
        target: Tick,
        authority: Key,
    ) -> Result<Option<Vec<u8>>, ()> {
        if self.idle() && self.until >= target {
            return Ok(None);
        }
        if self.until < archive.oldest || !archive.fits() {
            return Err(());
        }
        if let Some(&period) = self.seed.last() {
            let base = archive.basis(period, self.until).ok_or(())?;
            let end = (self.offset + 65000).min(base.len());
            let mut bytes = Message::Basis(period, end == base.len()).bytes();
            bytes.extend_from_slice(&base[self.offset..end]);
            self.offset = end;
            if end == base.len() {
                self.offset = 0;
                self.seed.pop();
            }
            return Ok(Some(bytes));
        }
        if !self.seeded {
            self.seeded = true;
            return Ok(Some(Message::Seeded.bytes()));
        }

        if self.until == target
            && let Some(&(period, end)) = self.retired.last()
        {
            let tick = self
                .until
                .max(period.first)
                .checked_add(self.offset as u32)
                .map_err(|_| ())?;
            if tick < end {
                let mut bytes = Message::Tail(period.key, tick).bytes();
                bytes.extend_from_slice(&archive.records.get(&(tick, period.key)).ok_or(())?.frame);
                self.offset += 1;
                return Ok(Some(bytes));
            }
            self.offset = 0;
            self.retired.pop();
            return Ok(Some(Message::Closed(period, end).bytes()));
        }

        // Pack already available rows across tick boundaries. Never wait
        // to fill a message. Large records travel alone at their usual limit.
        let mut packet = Message::History.bytes();
        let header = packet.len();
        let mut left = crate::wire::MAX_DECODED;
        let mut count = 0;
        while count < HISTORY_PARTS && (!self.pending.is_empty() || self.until < target) {
            if self.pending.is_empty() {
                let next = self.until.checked_add(1).map_err(|_| ())?;
                self.pending
                    .push(Message::Through(next, archive.sums.get(&next).copied()));
                for &(p, end) in archive.periods.values() {
                    if end == Some(self.until) {
                        self.pending.push(Message::Gone(p.key, self.until));
                    }
                    if p.key != authority
                        && p.first <= self.until
                        && end.is_none_or(|e| self.until < e)
                    {
                        self.pending.push(Message::Past(p.key, self.until));
                    }
                }
                // A zero-lead decision can introduce another input on this tick.
                self.pending.push(Message::Past(authority, self.until));
            }
            let message = self.pending.last().ok_or(())?;
            let mut bytes = message.bytes();
            let entry = match *message {
                Message::Past(key, tick) => Some(archive.records.get(&(tick, key)).ok_or(())?),
                _ => None,
            };
            let size = bytes.len() + entry.map_or(0, |e| e.frame.len());
            let expanded = entry.map_or(0, |e| e.raw.len());
            let fits = packet.len() + size <= HISTORY_BYTES && expanded <= left;
            if !fits && count > 0 {
                break;
            }
            if let Message::Through(next, _) = message {
                self.until = *next;
            }
            self.pending.pop();
            if !fits {
                if let Some(e) = entry {
                    bytes.extend_from_slice(&e.frame);
                }
                return Ok(Some(bytes));
            }
            packet.extend_from_slice(&bytes);
            if let Some(e) = entry {
                packet.extend_from_slice(&e.frame);
            }
            left -= expanded;
            count += 1;
        }
        if count == 1 {
            packet.drain(..header);
        }
        Ok(Some(packet))
    }
}
