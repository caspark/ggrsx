//! Each offer advances independently through the authority's archive. Only
//! one can own the next announcement. Neither polling an offer nor replacing
//! its tentative cut changes the playing mesh's receipt obligations.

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
    Arm(Key, u64, Tick),
    Reset,
    Cancel,
    Commit(Slot),
}

#[derive(PartialEq)]
enum Debt {
    Armed,
    AwaitingRelease,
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
    /// A blocked writer or a frozen guest must not accumulate an unlimited
    /// list of old setup and teardown requests. Return a slot on receipt of
    /// Released, not when the writer takes Reset.
    debts: BTreeMap<ClientId, BTreeMap<u64, Debt>>,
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
            debts: BTreeMap::new(),
            ends: BTreeMap::new(),
        }
    }

    pub fn initial(&mut self, key: Key) {
        self.serial = self.serial.max(key.serial);
        self.archive.add(Period::initial(key));
    }

    pub fn retire(&mut self, id: ClientId) {
        self.debts.remove(&id);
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
                resetting: false,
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
        offer.resetting = true;
        for (&to, debts) in &mut self.debts {
            if let Some(debt) = debts.get_mut(&round.number) {
                *debt = Debt::AwaitingRelease;
                control.send(to, Message::Reset(round.number));
            }
        }
    }

    pub fn withdraw(&mut self, id: ClientId, control: &mut Control) -> bool {
        self.reset(id, control);
        if self.offers.remove(&id).is_none() {
            return false;
        }
        self.retire(id);
        control.discard(id);
        true
    }

    pub fn export(&mut self, id: ClientId, confirmed: Tick) -> Result<Option<Vec<u8>>, ()> {
        let Some(offer) = self.offers.get_mut(&id) else {
            return Ok(None);
        };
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
                if self.debts.get_mut(&id)?.remove(&round) != Some(Debt::AwaitingRelease) {
                    return None;
                }
                if let Some(offer) = self.offers.get_mut(&id) {
                    offer.resetting = false;
                }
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
            Message::Vote(number, tick) if !self.preparing(id) => {
                // Votes already in flight when a cut was replaced have no
                // bearing on the new cut, even between the same endpoints.
                for offer in self.offers.values_mut() {
                    if let Some(round) = &mut offer.round
                        && round.number == number
                    {
                        if tick < round.cut || tick > round.cut.window_end(LEAD) {
                            return None;
                        }
                        round.votes.insert(id, tick);
                    }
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
            return self.arm(id, clock, peers, control);
        };
        if !offer.timely(round.cut, clock) {
            return Action::Reset;
        }
        if !round.ready
            || self
                .ends
                .get(&id)
                .is_some_and(|end| clock.assigned.window_end(offer.policy.lead.into()) <= *end)
        {
            return Action::Wait;
        }

        let Some(mut floor) = peers[&id].vote(clock.assigned) else {
            return Action::Wait;
        };
        for (&source, _) in peers.iter().filter(|(_, p)| p.committed) {
            let Some(&vote) = round.votes.get(&source) else {
                return Action::Wait;
            };
            floor = floor.min(vote);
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
                self.debts.get_mut(&to).unwrap().remove(&round.number);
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

    fn arm(
        &mut self,
        id: ClientId,
        clock: &Frontier,
        peers: &BTreeMap<ClientId, Peer>,
        control: &mut Control,
    ) -> Action {
        let offer = self.offers.get_mut(&id).unwrap();
        let cut = offer.target(clock.confirmed);
        if offer.resetting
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
            if self
                .debts
                .get(&period.key.id)
                .is_some_and(|d| d.len() >= self.limits.clients)
            {
                return Action::Wait;
            }
            sources.push(period);
        }

        let Some(number) = self.round.checked_add(1) else {
            return Action::Cancel;
        };
        let Some(closed) = self.archive.retired(cut) else {
            return Action::Cancel;
        };

        self.round = number;
        offer.cursor.retired = closed;
        offer.round = Some(Round {
            number,
            cut,
            armed: false,
            ready: false,
            votes: BTreeMap::new(),
        });
        self.debts
            .entry(id)
            .or_default()
            .insert(number, Debt::Armed);

        for p in sources {
            control.send(id, Message::Source(p, number, cut));
            if p.key != self.key {
                let future = p.announced.is_some() && p.first >= cut;
                control.send(
                    p.key.id,
                    Message::Arm(offer.key, number, cut, p.first, future),
                );
                self.debts
                    .entry(p.key.id)
                    .or_default()
                    .insert(number, Debt::Armed);
            }
        }
        Action::Arm(offer.key, number, cut)
    }
}

struct Offer {
    key: Key,
    policy: Admission,
    cursor: Cursor,
    seed: Tick,
    completed: Option<Tick>,
    round: Option<Round>,
    resetting: bool,
}

impl Offer {
    fn target(&self, confirmed: Tick) -> Tick {
        if let Some(round) = &self.round {
            return round.cut;
        }
        // Keep one real input available for the direct proof when the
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
        // The learner reserves 510 records beyond a vote of at most H+255.
        clock.completed - cut <= i64::from(self.policy.max_lag)
            && clock.assigned - cut <= i64::from(HISTORY - self.policy.span())
    }
}

struct Round {
    number: u64,
    /// Final history boundary shared by all senders for this whole round.
    cut: Tick,
    /// The writer has taken all history and retired suffixes for the cut.
    armed: bool,
    /// The learner completed replay and verified its direct routes.
    ready: bool,
    votes: BTreeMap<ClientId, Tick>,
}
