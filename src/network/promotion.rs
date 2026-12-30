//! Each offer advances independently through the authority's archive. Only
//! one can own the next announcement. Neither polling an offer nor replacing
//! its tentative cut changes an incumbent's receipt obligations.

use super::{
    Admission, ClientId, Control, HISTORY, Key, LEAD, Message, Peer, Period, PrepareError, Tick,
    wire,
};
use crate::{
    JoinLimits,
    admission::{Marker, Slot},
    archive::{Archive, Cursor},
};
use std::collections::BTreeMap;

/// The three clocks the authority checks before it promises a slot.
pub(super) struct Frontier {
    pub confirmed: Tick,
    pub completed: Tick,
    pub assigned: Tick,
}

pub(super) enum Action {
    Wait,
    Download(Key, u64, Tick),
    Reset,
    Cancel,
    Commit(Slot),
}

pub(super) struct Host {
    key: Key,
    limits: JoinLimits,
    /// Burn one serial before exposing any route, including cancelled ones.
    serial: u64,
    /// Replacing a cut must fence old packets between the same endpoints.
    round: u64,
    pub archive: Archive,
    offers: BTreeMap<ClientId, Offer>,
    pub pending: Option<Slot>,
    /// Keep a return guard until even a zero-lead activation leaves a gap.
    ends: BTreeMap<ClientId, Tick>,
}

impl Host {
    pub fn new(key: Key, limits: JoinLimits) -> Self {
        Self {
            key,
            limits,
            serial: 0,
            round: 0,
            archive: Archive::new(limits),
            offers: BTreeMap::new(),
            pending: None,
            ends: BTreeMap::new(),
        }
    }

    pub fn initial(&mut self, key: Key) {
        self.serial = self.serial.max(key.serial);
        self.archive.add(Period::initial(key));
    }

    pub fn close(&mut self, key: Key, end: Tick) {
        self.ends.insert(key.id, end);
        self.archive.close(key, end);
    }

    pub fn preparing(&self, id: ClientId) -> bool {
        self.offers.contains_key(&id)
    }

    pub fn candidates(&self) -> impl Iterator<Item = ClientId> + '_ {
        self.offers.keys().copied()
    }

    pub fn completed(&self, id: ClientId) -> Option<Tick> {
        self.offers.get(&id)?.completed
    }

    pub fn prepare(
        &mut self,
        id: ClientId,
        policy: Admission,
        seed: Tick,
        peers: &BTreeMap<ClientId, Peer>,
        control: &mut Control,
    ) -> Result<(), PrepareError> {
        if !policy.valid() {
            return Err(PrepareError::InvalidTiming);
        }
        if id == self.key.id
            || peers.contains_key(&id)
            || self.offers.contains_key(&id)
            || control.queued(id)
        {
            return Err(PrepareError::InUse);
        }

        let occupied = 1 + self.offers.len() + peers.values().filter(|p| p.committed).count();
        if occupied >= self.limits.clients || control.links() >= self.limits.clients {
            return Err(PrepareError::Capacity);
        }

        let cursor = self
            .archive
            .start(seed)
            .ok_or(PrepareError::HistoryUnavailable)?;
        self.serial = self.serial.checked_add(1).ok_or(PrepareError::Capacity)?;
        let key = Key {
            id,
            serial: self.serial,
        };
        self.offers.insert(
            id,
            Offer {
                key,
                policy,
                cursor,
                seed,
                completed: None,
                round: None,
                resetting: None,
            },
        );
        control.send(id, Message::Begin(key, seed, policy));
        Ok(())
    }

    pub fn reset(&mut self, id: ClientId, control: &mut Control) {
        let Some(offer) = self.offers.get_mut(&id) else {
            return;
        };
        let Some(round) = offer.round.take() else {
            return;
        };
        offer.cursor.reset();
        // There is no setup debt at any incumbent. Bound the one learner's
        // outstanding reset until its ordered reply comes back.
        offer.resetting = Some(round.number);
        control.send(id, Message::Reset(round.number));
    }

    pub fn withdraw(&mut self, id: ClientId, control: &mut Control) -> bool {
        if self.offers.remove(&id).is_none() {
            return false;
        }
        control.discard(id);
        true
    }

    pub fn export(&mut self, id: ClientId, confirmed: Tick) -> Result<Option<Vec<u8>>, ()> {
        let Some(offer) = self.offers.get_mut(&id) else {
            return Ok(None);
        };
        // Never offer a stream until its exact predecessor has arrived in
        // the ordered history. This removes the pending-basis datagram race.
        if let Some(round) = &mut offer.round
            && offer.cursor.until == round.cut
            && let Some(p) = round.sources.pop()
        {
            return Ok(Some(Message::Source(p, round.number, round.cut).bytes()));
        }
        let target = offer.target(confirmed);
        if let Some(bytes) = offer.cursor.next(&self.archive, target, self.key)? {
            return Ok(Some(bytes));
        }
        let Some(round) = &mut offer.round else {
            return Ok(None);
        };
        if round.armed {
            return Ok(None);
        }
        round.armed = true;
        Ok(Some(Message::Armed(round.number, round.cut).bytes()))
    }

    pub fn response(&mut self, id: ClientId, message: Message) -> Option<()> {
        match message {
            Message::Replayed(tick) => {
                let offer = self.offers.get_mut(&id)?;
                if !offer.cursor.seeded
                    || tick < offer.completed.unwrap_or(offer.seed)
                    || tick > offer.cursor.until
                {
                    return None;
                }
                offer.completed = Some(tick);
            }
            Message::Released(round) => {
                let offer = self.offers.get_mut(&id)?;
                if offer.resetting != Some(round) {
                    return None;
                }
                offer.resetting = None;
            }
            Message::Ready(number) => {
                let offer = self.offers.get_mut(&id)?;
                if let Some(round) = &mut offer.round
                    && round.number == number
                {
                    if !round.armed || offer.completed != Some(round.cut) {
                        return None;
                    }
                    round.ready = true;
                }
            }
            _ => return None,
        }
        Some(())
    }

    pub fn poll(
        &mut self,
        id: ClientId,
        clock: &Frontier,
        peers: &BTreeMap<ClientId, Peer>,
        control: &mut Control,
    ) -> Action {
        let Some(offer) = self.offers.get(&id) else {
            return Action::Wait;
        };
        let Some(round) = &offer.round else {
            return self.freeze_grant(id, clock, peers);
        };
        if !offer.timely(round.cut, clock) {
            return Action::Reset;
        }
        if !round.armed
            || self
                .ends
                .get(&id)
                .is_some_and(|end| clock.assigned.window_end(offer.policy.lead.into()) <= *end)
        {
            return Action::Wait;
        }

        // A seed or a replayed input is not evidence that the ordinary
        // datagram path works. Only this recipient can earn these receipts.
        let Some(destination) = peers.get(&id) else {
            // Every basis, source and retired tail is already in the ordered
            // channel. Race the last replay checks with the datagram pass.
            // No receipt can qualify until the learner confirms both.
            return Action::Download(offer.key, round.number, round.cut);
        };
        if !round.ready || destination.acked <= round.last_decision {
            return Action::Wait;
        }
        let mut floor = destination.acked.min(round.cut.window_end(LEAD));
        for (&source, peer) in peers.iter().filter(|(_, p)| p.committed) {
            let Some(delivery) = destination.forward.get(&source) else {
                return Action::Wait;
            };
            let Some(unstarted) = delivery.unstarted else {
                return Action::Wait;
            };
            let empty = unstarted
                && peer.period.is_some_and(|p| {
                    p.announced.is_some() && p.first >= round.cut && peer.rx.until == p.first
                });
            if delivery.serial != peer.serial || (delivery.acked <= delivery.origin && !empty) {
                return Action::Wait;
            }
            floor = floor.min(delivery.acked);
        }

        // Even an input assigned on the deadline leaves room for both the
        // guaranteed prefix and 255 further assignments without a new ACK.
        let span = offer.policy.span();
        let latest = floor.window_end(LEAD - span).min(Tick(u32::MAX - span - 1));
        if clock.assigned > latest {
            return Action::Wait;
        }

        let marker = Marker {
            key: offer.key,
            lead: offer.policy.lead,
            prefix: offer.policy.prefix,
        };
        let slot = Slot { marker, latest };
        for (&to, peer) in peers {
            if peer.committed || to == id {
                control.send(to, Message::Won(offer.key, round.number));
            }
        }
        self.offers.remove(&id);
        self.pending = Some(slot);
        Action::Commit(slot)
    }

    pub fn prune(&mut self, assigned: Tick) {
        self.ends.retain(|_, end| *end >= assigned);
    }

    fn freeze_grant(
        &mut self,
        id: ClientId,
        clock: &Frontier,
        peers: &BTreeMap<ClientId, Peer>,
    ) -> Action {
        let offer = self.offers.get_mut(&id).unwrap();
        let cut = offer.target(clock.confirmed);
        if offer.resetting.is_some()
            || !offer.cursor.idle()
            || offer
                .completed
                .is_none_or(|t| clock.completed - t > i64::from(offer.policy.max_lag))
            || !offer.timely(cut, clock)
        {
            return Action::Wait;
        }

        let mut sources = vec![Period::initial(self.key)];
        for p in peers.values().filter(|p| p.committed) {
            let Some(period) = p.period else {
                return Action::Wait;
            };
            sources.push(period);
        }

        let Some(number) = self.round.checked_add(1) else {
            return Action::Cancel;
        };
        let Some(closed) = self.archive.retired(cut) else {
            return Action::Cancel;
        };

        let last_decision = sources
            .iter()
            .chain(closed.iter().map(|(p, _)| p))
            .filter_map(|p| p.announced)
            .fold(cut, Tick::max);
        self.round = number;
        offer.cursor.retired = closed;
        offer.round = Some(Round {
            number,
            cut,
            armed: false,
            ready: false,
            sources,
            last_decision,
        });
        Action::Wait
    }
}

struct Offer {
    key: Key,
    policy: Admission,
    cursor: Cursor,
    seed: Tick,
    completed: Option<Tick>,
    round: Option<Round>,
    resetting: Option<u64>,
}

impl Offer {
    fn target(&self, confirmed: Tick) -> Tick {
        if let Some(round) = &self.round {
            return round.cut;
        }
        // Keep one real input available for the datagram proof when the
        // latency policy permits it. Never rewind issued history.
        let goal = confirmed.history_start(u32::from(self.policy.max_lag > 0));
        goal.min(
            self.completed
                .unwrap_or(self.seed)
                .window_end(wire::PACKET_RECORDS),
        )
        .max(self.cursor.until)
    }

    fn timely(&self, cut: Tick, clock: &Frontier) -> bool {
        // The learner reserves 510 records beyond a verified prefix of at most H+255.
        clock.completed - cut <= i64::from(self.policy.max_lag)
            && clock.assigned - cut <= i64::from(HISTORY - self.policy.span())
    }
}

struct Round {
    number: u64,
    /// Never commit a learner missing an earlier membership decision.
    last_decision: Tick,
    sources: Vec<Period>,
    /// Last historical grant for this attempt.
    cut: Tick,
    /// The writer has taken all history and retired suffixes for the cut.
    armed: bool,
    /// The learner installed closed tails and checked its completed replay.
    ready: bool,
}
