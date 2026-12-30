//! History has one writer and its own decoder per interval. Direct routes
//! start with a copy of the basis at the cut. Only the authority can order
//! those routes discarded, or make their accepted inputs irrevocable.

use super::{
    ClientId, Fact, Input, Key, Message, NetworkUpdate, Options, Peer, Period, Rollback, Tick,
    Trial, wire,
};
use crate::{
    archive::{INTERVAL, RECORD},
    wire::Receiver,
};
use std::collections::BTreeMap;
use std::collections::BTreeSet;

pub(super) struct Learner<I> {
    authority: ClientId,
    seed: Tick,
    prefix: u8,
    initial: Vec<Period>,
    partial: Option<(Period, Vec<u8>)>,
    seeded: bool,
    pub restored: bool,
    seed_bytes: usize,
    retired_bytes: usize,
    /// Preserve exact bases independently of disposable direct receivers.
    history: BTreeMap<Key, Receiver>,
    /// All historical records before this boundary have arrived.
    pub until: Tick,
    /// Compare replay results locally before they can become live reports.
    pub expected: BTreeMap<Tick, u128>,
    /// Completed replay, including work not yet reported on the control link.
    pub progress: Option<Tick>,
    reported: Option<Tick>,
    /// A closed stream can still have assigned inputs beyond the cut.
    retired: BTreeMap<Key, Receiver>,
    /// Metadata for the cut can precede an earlier winner's marker.
    pub awaiting: BTreeSet<Key>,
    /// Accepted direct inputs and closed tails stay here until commitment.
    pub staged: Vec<NetworkUpdate<I>>,
    round: Option<(u64, Tick)>,
    armed: bool,
    ready: bool,
}

impl<I: Input> Learner<I> {
    pub fn new(authority: ClientId) -> Self {
        Self {
            authority,
            seed: Tick::ZERO,
            prefix: 0,
            initial: Vec::new(),
            partial: None,
            seeded: false,
            restored: false,
            seed_bytes: 0,
            retired_bytes: 0,
            history: BTreeMap::new(),
            until: Tick::ZERO,
            expected: BTreeMap::new(),
            progress: None,
            reported: None,
            retired: BTreeMap::new(),
            awaiting: BTreeSet::new(),
            staged: Vec::new(),
            round: None,
            armed: false,
            ready: false,
        }
    }

    pub fn begin(&mut self, seed: Tick, prefix: u8) {
        self.seed = seed;
        self.until = seed;
        self.prefix = prefix;
    }

    pub fn snapshot(&self) -> Option<Tick> {
        (self.seeded && !self.restored).then_some(self.seed)
    }

    pub fn restore(&mut self, key: Key, options: Options) -> Rollback<I> {
        self.restored = true;
        Rollback::restored(key, options, self.seed, self.prefix, self.initial.drain(..))
    }

    pub fn feedback(&mut self, peers: &BTreeMap<ClientId, Peer>) -> Option<Message> {
        if self.progress != self.reported {
            self.reported = self.progress;
            return Some(Message::Replayed(self.reported?));
        }
        if self.armed
            && !self.ready
            && self.reported == Some(self.until)
            && self.expected.is_empty()
        {
            let (number, cut) = self.round?;
            // The sender must independently observe our ACK or probe echo.
            // A decoder installed at the cut is not evidence of delivery.
            for peer in peers.values() {
                if peer.rx.until <= cut.max(peer.period?.first) && !peer.trial.as_ref()?.echo {
                    return None;
                }
            }
            self.ready = true;
            return Some(Message::Ready(number));
        }
        None
    }

    fn basis(&mut self, p: Period, last: bool, bytes: &[u8], limit: usize) -> Option<()> {
        if !p.valid()
            || self.seeded
            || self.history.contains_key(&p.key)
            || p.announced.is_some_and(|t| t >= self.seed)
        {
            return None;
        }
        self.seed_bytes = self
            .seed_bytes
            .checked_add(bytes.len() + if last { INTERVAL } else { 0 })?;
        if self.seed_bytes > limit || (!last && bytes.is_empty()) {
            return None;
        }
        let (current, raw) = self.partial.get_or_insert((p, Vec::new()));
        if p != *current || bytes.len() > wire::MAX_DECODED - raw.len() {
            return None;
        }
        raw.extend_from_slice(bytes);
        if last {
            let (_, base) = self.partial.take()?;
            if p.first >= self.seed && !base.is_empty() {
                return None;
            }
            let mut rx = Receiver::default();
            rx.until = self.seed.max(p.first);
            rx.authority = (p.key.id == self.authority).then_some(self.authority);
            rx.base = base;
            self.history.insert(p.key, rx);
            self.initial.push(p);
        }
        Some(())
    }

    fn past(&mut self, key: Key, tick: Tick, bytes: &[u8]) -> Option<NetworkUpdate<I>> {
        if self.round.is_some_and(|(_, cut)| tick >= cut) || !self.seeded || self.until != tick {
            return None;
        }
        let rx = self.history.get_mut(&key)?;
        if rx.until != tick {
            return None;
        }
        let values = rx.accept(
            tick,
            bytes,
            tick.checked_add(1).ok()?,
            Tick::ZERO,
            &mut Tick::default(),
        )?;
        rx.recent.clear();
        let mut decisions = Vec::new();
        if let Some(period) = wire::decision(tick, bytes) {
            let mut rx = Receiver::default();
            rx.until = period.first;
            if self.history.insert(period.key, rx).is_some() {
                return None;
            }
            decisions.push(period);
        }
        Some(NetworkUpdate(Fact::Inputs {
            key,
            start: tick,
            values,
            decisions,
        }))
    }

    fn decoder(&self, key: Key, first: Tick) -> Option<Receiver> {
        let mut rx = Receiver::default();
        rx.until = first.max(self.until);
        if let Some(history) = self.history.get(&key) {
            if history.until != rx.until {
                return None;
            }
            rx.base.clone_from(&history.base);
        } else if first < self.until {
            return None;
        }
        Some(rx)
    }

    fn tail(&mut self, key: Key, tick: Tick, bytes: &[u8]) -> Option<()> {
        if !self.retired.contains_key(&key) {
            let rx = self.decoder(key, tick)?;
            self.retired.insert(key, rx);
        }
        let rx = self.retired.get_mut(&key)?;
        let value = rx.repair(self.authority, tick, bytes, None).ok()?;
        self.retired_bytes = self
            .retired_bytes
            .checked_add(RECORD + bytes.len() + rx.base.len())?;
        rx.recent.clear();
        self.staged
            .push(NetworkUpdate::inputs(key, tick, vec![value]));
        Some(())
    }

    pub fn reset(&mut self, number: u64) -> Option<()> {
        if self.round.is_some_and(|(n, _)| n != number) {
            return None;
        }
        self.retired_bytes = 0;
        self.armed = false;
        self.retired.clear();
        self.staged.clear();
        self.awaiting.clear();
        self.round = None;
        self.ready = false;
        Some(())
    }

    pub fn receive(
        &mut self,
        local: Key,
        options: Options,
        message: Message,
        rest: &[u8],
        peers: &mut BTreeMap<ClientId, Peer>,
        updates: &mut Vec<NetworkUpdate<I>>,
    ) -> Option<()> {
        let limits = options.joining?;
        match message {
            Message::Basis(p, last) if local.serial != 0 && p.key != local => {
                self.basis(p, last, rest, limits.bytes)?
            }
            Message::Seeded => {
                if self.seeded
                    || self.partial.is_some()
                    || !self.initial.iter().any(|p| p.key.id == self.authority)
                {
                    return None;
                }
                self.seeded = true;
            }
            Message::Past(key, tick) => {
                updates.push(self.past(key, tick, rest)?);
                if self.history.len() > limits.bytes / INTERVAL {
                    return None;
                }
            }
            Message::Gone(key, end) => {
                if self.until != end || self.history.remove(&key)?.until != end {
                    return None;
                }
                updates.push(NetworkUpdate::left(key, end));
            }
            Message::Through(tick, sum) => {
                if self.until.checked_add(1).ok()? != tick
                    || tick
                        > self
                            .reported
                            .unwrap_or(self.seed)
                            .window_end(wire::PACKET_RECORDS)
                    || self.history.values().any(|rx| rx.until < tick)
                    || options
                        .checksum_interval
                        .is_some_and(|n| tick.0.is_multiple_of(n.get()))
                        != sum.is_some()
                {
                    return None;
                }
                if let Some(value) = sum {
                    self.expected.insert(tick, value);
                }
                self.until = tick;
                updates.push(NetworkUpdate(Fact::Through(tick)));

                // Early datagrams can now be decoded by the normal timer path.
                if self.round.is_some_and(|(_, cut)| tick == cut) {
                    for peer in peers.values_mut().filter(|p| p.rx.awaiting_basis) {
                        let p = peer.period?;
                        peer.rx.base = self.decoder(p.key, p.first)?.base;
                        peer.rx.awaiting_basis = false;
                    }
                }
            }
            Message::Source(p, round, cut) => {
                if !p.valid()
                    || self.armed
                    || !self.seeded
                    || cut < self.until
                    || peers.len() >= limits.clients
                    || p.key.id == local.id
                    || peers.contains_key(&p.key.id)
                {
                    return None;
                }
                if *self.round.get_or_insert((round, cut)) != (round, cut) {
                    return None;
                }

                let mut rx = if cut == self.until {
                    self.decoder(p.key, p.first)?
                } else {
                    let mut rx = Receiver::default();
                    rx.until = cut.max(p.first);
                    rx.awaiting_basis = p.first < cut;
                    rx
                };
                rx.authority = (p.key.id == self.authority).then_some(self.authority);
                if p.announced.is_some_and(|t| t >= cut) {
                    self.awaiting.insert(p.key);
                }
                let peer = Peer {
                    serial: p.key.serial,
                    period: Some(p),
                    rx,
                    trial: Some(Trial {
                        round,
                        cut,
                        ..Trial::default()
                    }),
                    ..Peer::default()
                };
                peers.insert(p.key.id, peer);
            }
            Message::Tail(key, tick) => {
                if self.armed || self.round?.1 != self.until {
                    return None;
                }
                self.tail(key, tick, rest)?;
                if self.retired_bytes > limits.bytes {
                    return None;
                }
            }
            Message::Closed(p, end) => {
                self.retired_bytes = self.retired_bytes.checked_add(INTERVAL)?;
                if !p.valid()
                    || self.armed
                    || self.round?.1 != self.until
                    || self.retired_bytes > limits.bytes
                    || self
                        .retired
                        .remove(&p.key)
                        .map_or(self.until.max(p.first), |rx| rx.until)
                        != end
                {
                    return None;
                }
                if !self.history.contains_key(&p.key) {
                    self.awaiting.insert(p.key);
                }
                self.staged.push(NetworkUpdate::left(p.key, end));
            }
            Message::Armed(round, cut) => {
                if self.armed
                    || self.round != Some((round, cut))
                    || cut != self.until
                    || !peers.contains_key(&self.authority)
                    || !self.retired.is_empty()
                {
                    return None;
                }
                self.armed = true;
            }
            _ => return None,
        }
        Some(())
    }
}
