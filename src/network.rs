//! Gameplay, reliable control and timers can all make progress during a replay.

mod distribution;
mod promotion;
mod replay;
mod update;

use crate::{
    Admission, ClientId, Datagram, Departure, Desync, Event, Input, KickError, LocalUpdate,
    NetworkStats, Options, PrepareError, Rollback, Route, SessionCreationError, SessionFailure,
    Tick,
    admission::{Key, Period},
    control::{Control, Message, Sealed},
    peer::{Forward, PROBE, Peer, RESEND, Trial},
    rollback::Submission,
    wire::{self, HISTORY, Header, LEAD},
};
use promotion::{Action, Frontier, Host};
use replay::Learner;
use std::{
    collections::{BTreeMap, VecDeque},
    time::Duration,
};
pub(crate) use update::Fact;
pub use update::{NetworkUpdate, Update};

/// A Stop or the live suffix of an earlier admission can precede the
/// announcing authority input. Neither one can substitute for that input.
struct Waiting<I> {
    facts: Vec<NetworkUpdate<I>>,
    /// A loss before the announcement proves a count of zero transmitted
    /// records. It cannot tell us the absolute departure tick.
    empty: bool,
    /// The slot may resolve before the last recovery report arrives.
    resolved: Option<Resolution>,
}

#[derive(Clone, Copy)]
enum Resolution {
    Announced(Tick),
    Expired,
}

#[derive(Default)]
struct Replies(VecDeque<(Datagram, Option<ClientId>)>);

impl Replies {
    // The other route can be a logical endpoint of a timing exchange, or
    // the learner whose offer requires an incumbent path check. Cancelling
    // that route must also remove the unsent work on the physical link.
    fn send(&mut self, destination: ClientId, bytes: Vec<u8>, other: Option<ClientId>) {
        if self.0.len() < 4096 {
            self.0.push_back((Datagram { destination, bytes }, other));
        }
    }

    fn retire(&mut self, id: ClientId) {
        self.0
            .retain(|(packet, other)| packet.destination != id && *other != Some(id));
    }
}

#[derive(Default)]
struct Events {
    /// The game receives notices in arrival order.
    queue: VecDeque<Event>,
    /// The first failure takes priority over all notices and cannot be cleared.
    failure: Option<SessionFailure>,
}

impl Events {
    // Store the failure outside the queue. Even a full queue must report it
    // before ordinary events, and a late checksum must not replace the cause.
    fn fail(&mut self, failure: SessionFailure) {
        self.failure.get_or_insert(failure);
    }

    fn check(&self) -> Result<(), SessionFailure> {
        self.failure.map_or(Ok(()), Err)
    }

    fn push_back(&mut self, event: Event) {
        if self.queue.len() == 4096 {
            self.fail(SessionFailure::EventOverflow);
        } else {
            self.queue.push_back(event);
        }
    }
}

/// Own this alongside your transport. Each guest has one ordered control link
/// to the authority. The authority distributes every guest's original
/// records. Optional guest links can race the same records directly.
/// Service both channels and timers even when no simulation ticks are due.
pub struct Network<I> {
    local: ClientId,
    authority: ClientId,
    options: Options,
    peers: BTreeMap<ClientId, Peer>,
    /// The local key is assigned by the authority before opening gameplay routes.
    key: Key,
    /// A newcomer can participate in recovery before its start tick is known.
    period: Option<Period>,
    /// Completed snapshot eligible for export, including deliberate replays.
    confirmed: Tick,
    host: Option<Host>,
    learner: Option<Learner<I>>,
    waiting: BTreeMap<Key, Waiting<I>>,
    /// Completed simulation time for probes. Delay can put output.until ahead.
    next: Tick,
    output: wire::Output,
    distribution: distribution::Distribution,
    /// Ceiling reference after winning but before learning our own origin.
    bootstrap: Option<Tick>,
    outgoing: Replies,
    control: Control,
    updates: Vec<NetworkUpdate<I>>,
    /// Keep a separate window for each sender. A fast guest that disappears
    /// cannot evict comparable results from the remaining players.
    results: BTreeMap<ClientId, BTreeMap<Tick, u128>>,
    events: Events,
    ended: bool,
}

impl<I: Input> Network<I> {
    pub(crate) fn new(
        key: Key,
        authority: ClientId,
        clients: impl Iterator<Item = Key>,
        options: Options,
    ) -> Self {
        let local = key.id;
        let mut host = options
            .joining
            .filter(|_| local == authority)
            .map(|limits| Host::new(key, limits));
        let mut peers = BTreeMap::new();
        for remote in clients {
            if let Some(host) = &mut host {
                host.initial(remote);
            }
            if remote.id != local {
                let mut peer = Peer::initial(remote);
                peer.rx.authority =
                    (remote.id == authority && options.joining.is_some()).then_some(authority);
                peer.rx.capture = host.is_some();
                peer.rx.relay = local == authority;
                peers.insert(remote.id, peer);
            }
        }
        if local == authority {
            for source in peers.values().filter_map(|p| p.period).collect::<Vec<_>>() {
                for (&id, peer) in &mut peers {
                    if id != source.key.id {
                        peer.forward
                            .insert(source.key.id, Forward::new(source, Tick::ZERO));
                    }
                }
            }
        }
        Self {
            local,
            authority,
            options,
            key,
            period: Some(Period::initial(key)),
            confirmed: Tick::ZERO,
            host,
            learner: None,
            waiting: BTreeMap::new(),
            peers,
            next: Tick::ZERO,
            output: wire::Output::default(),
            distribution: distribution::Distribution::default(),
            bootstrap: None,
            outgoing: Replies::default(),
            control: Control::default(),
            updates: Vec::new(),
            results: BTreeMap::new(),
            events: Events::default(),
            ended: false,
        }
    }

    /// Start the network side of a fresh admission. Authenticate a new
    /// ordered connection to the authority before exchanging messages. Use
    /// the same options for joining and packet sizes as the existing game.
    pub fn join(
        local: ClientId,
        authority: ClientId,
        options: Options,
    ) -> Result<Self, SessionCreationError> {
        if local == authority {
            return Err(SessionCreationError::DuplicateClient(local));
        }
        if options
            .joining
            .is_none_or(|l| l.clients < 2 || l.ticks == 0 || l.bytes == 0)
        {
            return Err(SessionCreationError::InvalidJoinLimits);
        }
        options.validate()?;
        let mut network = Self::new(
            Key {
                id: local,
                serial: 0,
            },
            authority,
            std::iter::empty(),
            options,
        );
        network.period = None;
        network.learner = Some(Learner::new(authority));
        Ok(network)
    }

    /// Snapshot to restore, once the decoding bases and roster are complete.
    /// Check that the application transfer belongs to this particular channel.
    pub fn snapshot_tick(&self) -> Option<Tick> {
        if self.ended || self.events.failure.is_some() {
            return None;
        }
        self.learner.as_ref()?.snapshot()
    }

    /// Call once after verifying and restoring the matching application
    /// snapshot. Keep this rollback instance for live play. Set the desired
    /// delay before participation; it starts at the guaranteed prefix.
    /// Hand off progress even if the first replay attempt has no batch.
    pub fn start_replay(&mut self, tick: Tick) -> Option<Rollback<I>> {
        if self.snapshot_tick()? != tick {
            return None;
        }
        Some(self.learner.as_mut()?.restore(self.key, self.options))
    }

    /// Offer a fresh authenticated connection a confirmed snapshot. Pin the
    /// returned snapshot and send it on the application's own channel. If it
    /// is no longer available, call [`Self::cancel`]. The offer is independent
    /// of other transfers. Keep polling every control link, including this one.
    pub fn prepare(&mut self, id: ClientId, policy: Admission) -> Result<Tick, PrepareError> {
        if self.ended || self.events.failure.is_some() {
            return Err(PrepareError::Unavailable);
        }
        let host = self.host.as_mut().ok_or(PrepareError::Unavailable)?;
        host.prepare(id, policy, self.confirmed, &self.peers, &mut self.control)?;
        Ok(self.confirmed)
    }

    /// Withdraw an authority offer. False means there is no such preparation;
    /// use [`Self::kick`] if a commitment won the race. Drain the old control
    /// writer, or report link loss, before reusing this ID.
    pub fn cancel(&mut self, id: ClientId) -> bool {
        if self.ended || !self.withdraw(id) {
            return false;
        }
        self.control.terminal(id, Message::Cancel);
        true
    }

    /// Enable or disable direct copies of our own inputs to guest `id`.
    /// Only the sender needs to enable copies. Send each copy directly to
    /// its destination or drop it if that path is unavailable. The authority
    /// still distributes the same inputs and handles retries. When enabled,
    /// we also send occasional direct probes and answer the guest's probes.
    /// Disable on path loss to clear [`NetworkStats::shortcut_round_trip`].
    ///
    /// Returns `false` unless both endpoints are committed guests. A replacement
    /// connection starts with copies disabled, even under the same client ID.
    pub fn set_shortcut(&mut self, id: ClientId, enabled: bool) -> bool {
        if self.local == self.authority || id == self.authority || self.learner.is_some() {
            return false;
        }
        let Some(peer) = self.peers.get_mut(&id).filter(|p| p.committed) else {
            return false;
        };
        if peer.shortcut && !enabled {
            peer.opening = None;
            peer.shortcut_timing = Default::default();
        }
        peer.shortcut = enabled;
        true
    }

    /// Logical participants by stable ID. Guests need physical paths only
    /// to the authority. Discard obsolete setup work on each roster change.
    pub fn routes(&self) -> impl Iterator<Item = (ClientId, Route)> + '_ {
        self.peers
            .keys()
            .copied()
            .chain(
                self.host
                    .iter()
                    .flat_map(Host::candidates)
                    .filter(|id| !self.peers.contains_key(id)),
            )
            .chain(
                (self.learner.is_some() && !self.peers.contains_key(&self.authority))
                    .then_some(self.authority),
            )
            .filter_map(|id| Some((id, self.route(id)?)))
    }

    /// Returns `None` after a route is retired. Its reliable writer may still
    /// owe a terminal message. See [`Self::pop_reliable`].
    pub fn route(&self, id: ClientId) -> Option<Route> {
        if self.ended {
            return None;
        }
        if self.preparing(id) || (self.learner.is_some() && id == self.authority) {
            return Some(Route::Preparing);
        }
        let peer = self.peers.get(&id)?;
        Some(if peer.playing {
            Route::Playing
        } else if peer.committed {
            Route::Committed
        } else {
            Route::Preparing
        })
    }

    /// Last completed replay tip reported for this offer, if any.
    pub fn replayed_until(&self, id: ClientId) -> Option<Tick> {
        self.host.as_ref()?.completed(id)
    }

    fn preparing(&self, id: ClientId) -> bool {
        self.host.as_ref().is_some_and(|h| h.preparing(id))
    }

    fn withdraw(&mut self, id: ClientId) -> bool {
        if !self
            .host
            .as_mut()
            .is_some_and(|h| h.withdraw(id, &mut self.control))
        {
            return false;
        }
        self.forget(id);
        true
    }

    fn forget(&mut self, id: ClientId) {
        self.peers.remove(&id);
        self.outgoing.retire(id);
    }

    fn revise(&mut self) {
        if let Some(host) = &self.host {
            for id in host.candidates().collect::<Vec<_>>() {
                self.reset(id);
            }
        }
    }

    fn reset(&mut self, id: ClientId) {
        self.host.as_mut().unwrap().reset(id, &mut self.control);
        self.forget(id);
    }

    fn download(&mut self, key: Key, round: u64, cut: Tick) {
        let mut peer = Peer {
            serial: key.serial,
            trial: Some(Trial {
                round,
                cut,
                origin: cut,
                mixed: false,
            }),
            acked: cut,
            sent_until: cut,
            pending_send: true,
            ..Peer::default()
        };
        peer.rx.capture = true;
        peer.rx.relay = true;
        for (&id, source) in &self.peers {
            if let Some(period) = source.period {
                peer.forward.insert(id, Forward::new(period, cut));
            }
        }
        self.peers.insert(key.id, peer);
        self.check_paths(key.id);
    }

    // No incumbent allocates a candidate peer. Challenge the existing host
    // link and match the echo against the current offer at the authority.
    fn check_paths(&mut self, candidate: ClientId) {
        let peer = &self.peers[&candidate];
        let Some(trial) = &peer.trial else { return };
        for (&id, source) in &peer.forward {
            if source.unstarted.is_none() {
                let bytes = postcard::to_allocvec(&(
                    self.key.serial.max(source.serial),
                    Header::Probe,
                    trial.round,
                ))
                .unwrap();
                self.outgoing.send(id, bytes, Some(candidate));
            }
        }
    }

    fn export(&mut self, id: ClientId) -> Option<Vec<u8>> {
        match self.host.as_mut()?.export(id, self.confirmed) {
            Ok(bytes) => bytes,
            Err(()) => {
                self.cancel(id);
                self.control.pop(id)
            }
        }
    }

    fn coordinate(&mut self) {
        let Some(host) = &mut self.host else {
            return;
        };
        host.prune(self.output.until);
        if host.pending.is_some() || self.control.recovering() {
            return;
        }
        let clock = Frontier {
            confirmed: self.confirmed,
            completed: self.next,
            assigned: self.output.until,
        };
        for id in host.candidates().collect::<Vec<_>>() {
            match self
                .host
                .as_mut()
                .unwrap()
                .poll(id, &clock, &self.peers, &mut self.control)
            {
                Action::Wait => (),
                Action::Cancel => {
                    self.cancel(id);
                }
                Action::Download(key, number, cut) => self.download(key, number, cut),
                Action::Reset => self.reset(id),
                Action::Commit(slot) => {
                    self.outgoing.retire(id);
                    self.peers.get_mut(&id).unwrap().committed = true;
                    self.updates.push(NetworkUpdate(Fact::Admitted(slot)));
                    self.revise();
                    break;
                }
            }
        }
    }

    fn resolve_slot(&mut self, start: Tick, end: Tick, records: &[wire::Record]) {
        let Some(host) = &mut self.host else {
            return;
        };
        let Some(slot) = host.pending else {
            return;
        };
        // A group starting on the deadline can extend beyond it. Look for
        // the marker before applying either expiry or the new ACK constraint.
        if records.first().and_then(|r| r.marker) == Some(slot.marker) && start <= slot.latest {
            host.pending = None;
            let Some(period) = slot.marker.period(start) else {
                self.events.fail(SessionFailure::InvalidHandoff);
                return;
            };
            host.archive.add(period);
            self.activate(period);
        } else if end > slot.latest {
            host.pending = None;
            let key = slot.marker.key;
            self.remove(key.id, Departure::Kicked, None);
            for (&id, p) in &self.peers {
                if p.committed {
                    self.control.send(id, Message::Absent(key));
                }
            }
            self.resolve(key, Resolution::Expired);
        }
    }

    fn feedback(&mut self) -> Option<Vec<u8>> {
        self.learner
            .as_mut()?
            .feedback()
            .map(|message| message.bytes())
    }

    // Won is ordered before Stop. A marker can precede Won, so either can
    // create a committed route. Only the marker grants the decoding origin.
    fn committed_peer(&mut self, key: Key) -> Option<&mut Peer> {
        if key.serial == 0 || key.id == self.local || key.id == self.authority {
            return None;
        }
        if !self.peers.contains_key(&key.id)
            && self.peers.len() + 1 >= self.options.joining?.clients
        {
            return None;
        }
        let peer = self.peers.entry(key.id).or_insert_with(|| Peer {
            serial: key.serial,
            committed: true,
            ..Peer::default()
        });
        (peer.committed && peer.serial == key.serial).then_some(peer)
    }

    fn learn(&mut self, message: Message, rest: &[u8]) -> Option<()> {
        self.options.joining?;
        match message {
            Message::Begin(key, seed, policy)
                if key.id == self.local
                    && self.key.serial == 0
                    && key.serial != 0
                    && policy.valid() =>
            {
                self.key = key;
                self.learner.as_mut()?.begin(seed, policy.prefix);
            }
            Message::Reset(number) => {
                self.learner.as_mut()?.reset(number)?;
                self.peers.clear();
                self.outgoing.0.clear();
                self.distribution = distribution::Distribution::default();
                self.control.send(self.authority, Message::Released(number));
            }
            Message::Won(key, number) => {
                if key == self.key {
                    if self.peers.get(&self.authority)?.trial.as_ref()?.round != number {
                        return None;
                    }
                    self.promote();
                } else {
                    if self.learner.is_some() {
                        return None;
                    }
                    self.committed_peer(key)?;
                }
            }
            Message::Absent(key) => {
                let wait = self.waiting.get(&key)?;
                if !wait.empty || wait.resolved.is_some() {
                    return None;
                }
                self.resolve(key, Resolution::Expired);
            }
            Message::Cancel if self.learner.is_some() => {
                self.events.push_back(Event::Cancelled);
                self.end();
            }
            _ => self.learner.as_mut()?.receive(
                self.key,
                self.options,
                message,
                rest,
                &mut self.peers,
                &mut self.updates,
            )?,
        }
        Some(())
    }

    fn promote(&mut self) {
        let Some(learner) = self.learner.take() else {
            return;
        };
        self.bootstrap = self
            .peers
            .get(&self.authority)
            .and_then(|p| p.trial.as_ref())
            .map(|t| t.cut);
        for peer in self.peers.values_mut() {
            peer.committed = true;
        }
        self.updates.push(NetworkUpdate(Fact::Live));
        for key in learner.awaiting {
            self.wait(key, false);
        }
        for fact in learner.staged {
            self.publish(fact);
        }
    }

    fn accepted(&mut self, id: ClientId, start: Tick, values: Vec<I>) {
        let peer = self.peers.get_mut(&id).unwrap();
        let key = Key {
            id,
            serial: peer.serial,
        };
        if let Some(host) = &mut self.host {
            host.archive.capture(key, &mut peer.rx);
        }
        if self.local == self.authority {
            for destination in self.peers.values_mut() {
                if let Some(delivery) = destination.forward.get_mut(&id) {
                    delivery.pending_send = true;
                }
            }
        }
        let peer = &self.peers[&id];
        let decisions: Vec<_> = if id == self.authority {
            start
                .ticks_until(peer.rx.until)
                .filter_map(|tick| wire::decision(tick, &peer.rx.recent[&tick]))
                .collect()
        } else {
            Vec::new()
        };
        let won = decisions.iter().any(|p| p.key == self.key);
        let fact = NetworkUpdate(Fact::Inputs {
            key,
            start,
            values,
            decisions,
        });
        if let Some(l) = &mut self.learner {
            l.staged.push(fact);
            if won {
                self.promote();
            }
        } else {
            self.publish(fact);
        }
    }

    fn wait(&mut self, key: Key, empty: bool) {
        self.waiting.entry(key).or_insert(Waiting {
            facts: Vec::new(),
            empty,
            resolved: None,
        });
    }

    fn publish(&mut self, fact: NetworkUpdate<I>) {
        let key = match &fact.0 {
            Fact::Inputs { key, .. } | Fact::Left { key, .. } => *key,
            _ => unreachable!(),
        };
        if let Some(wait) = self.waiting.get_mut(&key) {
            wait.facts.push(fact);
            if let Some(resolution) = wait.resolved {
                self.resolve(key, resolution);
            }
            return;
        }
        if let Fact::Left { end, .. } = fact.0
            && let Some(host) = &mut self.host
        {
            host.close(key, end);
        }
        let decisions = match &fact.0 {
            Fact::Inputs { decisions, .. } => decisions.clone(),
            _ => Vec::new(),
        };
        self.updates.push(fact);
        for p in decisions {
            self.activate(p);
        }
    }

    fn activate(&mut self, p: Period) {
        if p.key == self.key {
            self.period = Some(p);
            self.bootstrap = None;
            self.output.until = p.first;
            for peer in self.peers.values_mut().filter(|p| p.committed) {
                peer.sent_until = p.first;
                peer.acked = p.first;
            }
        } else if self.local == self.authority {
            // If the guest disappeared before the marker, only the zero
            // count recovery remains. Never reopen a sealed receiver.
            if let Some(peer) = self
                .peers
                .get_mut(&p.key.id)
                .filter(|peer| peer.serial == p.key.serial)
            {
                peer.period = Some(p);
                peer.rx.until = p.first;
                peer.pending_send = true;
                for (&id, destination) in &mut self.peers {
                    if destination.committed && id != p.key.id {
                        destination
                            .forward
                            .insert(p.key.id, Forward::new(p, Tick::ZERO));
                    }
                }
            }
        } else if !self.waiting.contains_key(&p.key) {
            let Some(peer) = self.committed_peer(p.key) else {
                self.events
                    .fail(SessionFailure::InvalidControl(self.authority));
                return;
            };
            if peer.period.is_none() {
                peer.period = Some(p);
                peer.rx.until = p.first;
            }
        }
        self.resolve(p.key, Resolution::Announced(p.first));
    }

    fn resolve(&mut self, key: Key, resolution: Resolution) {
        let Some(wait) = self.waiting.get_mut(&key) else {
            return;
        };
        // Before the authority released a marker, recovery proved only that
        // there were no transmitted records. Interpret that fact at F once
        // known, or consume it silently if the deadline passed unmarked.
        if wait.empty && wait.facts.is_empty() {
            wait.resolved = Some(resolution);
            return;
        }
        let wait = self.waiting.remove(&key).unwrap();
        if wait.empty {
            if let Resolution::Announced(end) = resolution {
                self.publish(NetworkUpdate::left(key, end));
            }
        } else {
            for fact in wait.facts {
                self.publish(fact);
            }
        }
    }

    /// Drain completely. Before [`Self::start_replay`] this keeps historical
    /// updates in the network. Move the values into an ordered inbox if rollback
    /// runs elsewhere. A newer measurement may replace an old measurement,
    /// but each input and each final stream end must reach the game.
    pub fn drain_updates(&mut self) -> impl Iterator<Item = NetworkUpdate<I>> {
        if self.events.failure.is_some() {
            self.updates.clear();
        }
        let count = if self.learner.as_ref().is_some_and(|l| !l.restored) {
            0
        } else {
            self.updates.len()
        };
        self.updates.drain(..count)
    }

    /// Apply assignments and progress from the matching [`crate::Rollback`]
    /// once, in order. Check [`Self::pop_event`] before sending packets.
    pub fn apply(&mut self, update: LocalUpdate) {
        if self.ended || self.events.failure.is_some() {
            return;
        }

        match update.0 {
            Submission::Assignments { start, records } => {
                let Ok(end) = start.checked_add(records.len() as u32) else {
                    self.events.fail(SessionFailure::InvalidHandoff);
                    return;
                };

                if start != self.output.until || self.period.is_none() {
                    self.events.fail(SessionFailure::InvalidHandoff);
                    return;
                }
                if self.host.is_some() {
                    self.resolve_slot(start, end, &records);
                }

                // Each input from B carries a receipt for the prefix used to
                // produce it. With our newest receipt at n, we have at most
                // n + LEAD inputs from B and can assign at most LEAD more.
                if self.peers.iter().any(|(&id, peer)| {
                    (self.local == self.authority || id == self.authority)
                        && peer.binding()
                        && end - peer.acked > i64::from(HISTORY)
                }) {
                    self.events.fail(SessionFailure::InvalidHandoff);
                    return;
                }

                self.output.until = end;
                if !self.peers.is_empty() || self.options.joining.is_some() {
                    for (tick, mut record) in start.ticks_until(end).zip(records) {
                        if let Some(host) = &mut self.host {
                            let Some(raw) = record.raw.take() else {
                                self.events.fail(SessionFailure::InvalidHandoff);
                                return;
                            };
                            host.archive.record(
                                self.key,
                                tick,
                                record.bytes.as_slice().into(),
                                raw,
                            );
                        }
                        self.output.records.insert(tick, record);
                    }
                    let first = self.period.unwrap().first;
                    for (&id, peer) in &mut self.peers {
                        peer.pending_send = true;
                        if self.local != self.authority && id != self.authority && peer.committed {
                            // The first assignment can include up to 127 delay
                            // fills. A last-two copy alone would have no basis.
                            if start == first {
                                peer.opening = Some(start..end);
                            } else if !peer.shortcut || end - first > i64::from(LEAD) {
                                // Never accumulate an optional backlog if the
                                // application stops pulling mid-pass.
                                peer.opening = None;
                            }
                        }
                    }
                    self.retire_records();
                }
            }
            Submission::Progress {
                next,
                confirmed,
                checksums,
            } => {
                let limit = self.period.map_or_else(
                    || {
                        self.peers
                            .get(&self.authority)
                            .map_or(self.next, |p| p.rx.until)
                            .max(self.learner.as_ref().map_or(self.next, |l| l.until))
                    },
                    |_| self.output.until,
                );
                if next < self.next
                    || next > limit
                    || confirmed < self.confirmed
                    || confirmed > next
                {
                    self.events.fail(SessionFailure::InvalidHandoff);
                    return;
                }
                self.next = next;
                self.confirmed = confirmed;
                if let Some(learner) = &mut self.learner {
                    learner.progress = Some(next);
                }
                for (tick, value) in checksums {
                    if let Some(host) = &mut self.host {
                        host.archive.checksum(tick, value);
                    }
                    if let Some(learner) = &mut self.learner
                        && tick <= learner.until
                    {
                        if learner.expected.remove(&tick) != Some(value) {
                            self.events.fail(SessionFailure::ReplayMismatch(tick));
                            return;
                        }
                    } else {
                        self.observe_checksum(self.local, tick, value);
                    }
                }
            }
        }
    }

    fn retire_records(&mut self) {
        let ack = if self.options.joining.is_some() {
            self.output.until.history_start(HISTORY)
        } else if self.local != self.authority {
            // A fast upload ACK may precede the next shortcut pull. Keep
            // only the unsent opening pass and the usual two recent records.
            let mut floor = self.output.until.history_start(2);
            for (&id, peer) in &self.peers {
                if id == self.authority {
                    floor = floor.min(peer.acked);
                } else if peer.shortcut
                    && let Some(range) = &peer.opening
                {
                    floor = floor.min(range.start);
                }
            }
            floor
        } else {
            self.peers
                .values()
                .map(|peer| peer.acked)
                .min()
                .unwrap_or(self.output.until)
        };
        while self
            .output
            .records
            .first_key_value()
            .is_some_and(|(&tick, _)| tick < ack)
        {
            self.output.records.pop_first();
        }
    }

    /// Gameplay measurements for committed clients. Preparations appear
    /// only in [`Self::routes`]. A sealed route has no stats even
    /// when the last controls from that client have yet to be simulated.
    pub fn network_stats(&self, id: ClientId) -> Option<NetworkStats> {
        let peer = self.peers.get(&id)?;
        if !peer.committed {
            return None;
        }
        if self.local != self.authority && id != self.authority {
            return Some(NetworkStats {
                received_until: peer.rx.until,
                shortcut_round_trip: peer.shortcut_timing.round_trip,
                shortcut_inputs: peer.rx.shortcut_inputs,
                relayed_inputs: peer.rx.relayed_inputs,
                ..peer.stats
            });
        }
        Some(NetworkStats {
            received_until: peer.rx.until,
            send_from: self
                .period
                .map_or(Tick::ZERO, |p| p.first)
                .max(peer.trial.as_ref().map_or(Tick::ZERO, |t| t.origin)),
            sent_until: peer.sent_until,
            acked_until: peer.acked,
            unacked_inputs: self.output.until.0.saturating_sub(peer.acked.0),
            ..peer.stats
        })
    }

    /// A positive value estimates how many simulation ticks this machine is
    /// ahead of the slowest measured playing peer. Servicing the network
    /// timer drops a measurement after two seconds without a matched reply.
    /// With no recent measurements the session returns zero.
    pub fn tick_advantage(&self) -> f64 {
        self.peers
            .values()
            .filter(|p| p.playing && p.stats.round_trip.is_some())
            .map(|p| p.stats.tick_advantage)
            .reduce(f64::max)
            .unwrap_or_default()
    }

    /// Poll after processing packets and timers, even when no tick is due.
    /// `Ok(None)` means the queue is empty. A failure takes priority over
    /// every queued event. Stop polling on `Err`: it returns the same cause
    /// on every subsequent call, even after a worker finishes an earlier batch.
    pub fn pop_event(&mut self) -> Result<Option<Event>, SessionFailure> {
        self.events.check()?;
        Ok(self.events.queue.pop_front())
    }

    /// Send each returned datagram to its destination. Call again until this
    /// returns `None`, including after an advance that produced no simulation
    /// work. The session counts the packet as sent even if the network loses
    /// it. Once the session fails, it returns no more datagrams.
    pub fn pop_datagram(&mut self) -> Option<Datagram> {
        if self.ended || self.events.failure.is_some() {
            return None;
        }

        self.outgoing
            .0
            .pop_front()
            .map(|(packet, _)| packet)
            .or_else(|| distribution::pop_distribution(self))
            .or_else(|| {
                self.peers.iter_mut().find_map(|(&destination, peer)| {
                    let header = peer.shortcut_timing.pop()?;
                    Some(Datagram {
                        destination,
                        bytes: header.bytes(self.key.serial.max(peer.serial), None),
                    })
                })
            })
    }

    // Only timing probes make a logical guest-to-guest round trip. At the
    // authority the trailing destination serial becomes the source serial.
    fn send_timing(&mut self, id: ClientId, header: Header) {
        let via = self.local != self.authority && id != self.authority;
        let destination = if via { self.authority } else { id };
        let Some(hop) = self.peers.get(&destination) else {
            return;
        };
        let mut bytes = header.bytes(self.key.serial.max(hop.serial), None);
        if via {
            bytes.extend(postcard::to_allocvec(&self.peers[&id].serial).unwrap());
        }
        self.outgoing.send(destination, bytes, via.then_some(id));
    }

    /// Use the same monotonic clock for `now` and [`Self::handle_timeout`].
    /// Pass the arrival time and the sender's authenticated ID for this session.
    /// Only the authority can forward another client's input. For those
    /// packets, pass the authority's ID. Pass authenticated guest copies
    /// even while your route still shows [`Route::Preparing`]: the sender
    /// may have learned of your commitment before you did.
    ///
    /// Returns `true` if this packet counts as contact with the sender.
    /// Malformed framing never counts. For a packet with several sections,
    /// at least one must be accepted. Duplicates and valid timing exchanges
    /// count. Inputs buffered behind a gap do not count, even after decoding.
    ///
    /// Diagnostic shortcut probes and replies never count as contact.
    /// A forwarded input does not refresh the original guest's
    /// [`NetworkStats::last_received`]. A timing exchange with that guest does.
    pub fn receive_datagram(&mut self, now: Duration, id: ClientId, data: &[u8]) -> bool {
        if self.ended || self.events.failure.is_some() || data.len() > self.options.max_bytes {
            return false;
        }
        if data.first() == Some(&0) {
            return distribution::receive_distribution(self, now, id, data);
        }
        let Some(hop) = self.peers.get(&id) else {
            return false;
        };
        let Ok(((generation, header), rest)) = postcard::take_from_bytes::<(u64, Header)>(data)
        else {
            return false;
        };
        if generation != hop.serial.max(self.key.serial) {
            return false;
        }
        if self.local != self.authority && id != self.authority {
            if hop.shortcut && rest.is_empty() {
                self.peers
                    .get_mut(&id)
                    .unwrap()
                    .shortcut_timing
                    .receive(now, header);
            }
            return false;
        }
        match header {
            Header::Probe if id == self.authority => {
                let Ok((round, [])) = postcard::take_from_bytes::<u64>(rest) else {
                    return false;
                };
                let unstarted = self.period.is_none_or(|p| self.output.until == p.first);
                let bytes =
                    postcard::to_allocvec(&(generation, Header::Echo, round, unstarted)).unwrap();
                self.outgoing.send(id, bytes, None);
            }
            Header::Echo if self.local == self.authority && hop.binding() => {
                let Ok(((round, unstarted), [])) = postcard::take_from_bytes::<(u64, bool)>(rest)
                else {
                    return false;
                };
                let Some(delivery) = self
                    .peers
                    .values_mut()
                    .find(|p| !p.committed && p.trial.as_ref().is_some_and(|t| t.round == round))
                    .and_then(|p| p.forward.get_mut(&id))
                else {
                    return false;
                };
                // Out-of-order replies cannot turn a started stream back into
                // a future one. A live input always requires a real receipt.
                delivery.unstarted = Some(unstarted && delivery.unstarted.unwrap_or(true));
            }
            Header::Ping { .. } | Header::Pong { .. } => {
                let logical = if rest.is_empty() {
                    id
                } else {
                    let Ok((serial, [])) = postcard::take_from_bytes::<u64>(rest) else {
                        return false;
                    };
                    let Some((&other, peer)) = self
                        .peers
                        .iter()
                        .find(|(_, p)| p.serial == serial && p.binding())
                    else {
                        return false;
                    };
                    if other == id || !hop.binding() {
                        return false;
                    }
                    if self.local == self.authority {
                        let bytes = postcard::to_allocvec(&(
                            self.key.serial.max(peer.serial),
                            header,
                            hop.serial,
                        ))
                        .unwrap();
                        self.outgoing.send(other, bytes, Some(id));
                        self.contact(id, now);
                        return true;
                    }
                    other
                };
                let peer = self.peers.get_mut(&logical).unwrap();
                match header {
                    Header::Ping { sent, tick }
                        if peer.binding()
                            && tick.0.abs_diff(self.next.0) <= HISTORY
                            && self.period.is_some_and(|p| self.next >= p.join)
                            && peer.period.is_some_and(|p| tick >= p.join) =>
                    {
                        peer.playing = true;
                        self.send_timing(
                            logical,
                            Header::Pong {
                                sent,
                                tick,
                                remote: self.next,
                            },
                        );
                    }
                    Header::Pong { sent, tick, remote }
                        if peer.binding()
                            && peer.period.is_some_and(|p| remote >= p.join)
                            && peer.observe(sent, now, tick, remote, self.next) =>
                    {
                        peer.playing = true;
                    }
                    _ => return false,
                }
                if logical != id {
                    // A routed ping or matched pong is also a contact with
                    // its origin. A retry of cached gameplay data is not.
                    self.contact(logical, now);
                }
            }
            _ => return false,
        }
        self.contact(id, now);
        true
    }

    fn contact(&mut self, id: ClientId, now: Duration) {
        let stats = &mut self.peers.get_mut(&id).unwrap().stats;
        stats.last_received = stats.last_received.max(Some(now));
    }

    /// Absolute deadline on the clock used for arrivals. A deadline in the
    /// past means more work is ready, including buffered input decoding.
    pub fn next_timeout(&self) -> Option<Duration> {
        if self.ended || self.events.failure.is_some() {
            return None;
        }
        self.peers
            .values()
            .map(|peer| {
                if peer.rx.ready() {
                    Duration::ZERO
                } else {
                    let due = peer.probe.min(peer.retry);
                    peer.sample_deadline.map_or(due, |expiry| expiry.min(due))
                }
            })
            .min()
    }

    /// Service retries, probes and deferred decoding. Early calls are harmless.
    /// Choose a recent clock origin so deadlines can advance past `now`.
    pub fn handle_timeout(&mut self, now: Duration) {
        if self.ended || self.events.failure.is_some() {
            return;
        }
        let mut decoded = Vec::new();
        let mut challenges = Vec::new();
        let mut pings = Vec::new();
        for (&id, peer) in &mut self.peers {
            peer.expire_sample(now);
            // Diagnostics use existing timer wakes, never a new deadline.
            peer.shortcut_timing.expire(now);
            if peer.rx.ready() {
                let start = peer.rx.until;
                let mut values = Vec::new();
                peer.rx.resume(
                    wire::MAX_DECODED,
                    i64::from(wire::PACKET_RECORDS),
                    &mut values,
                    &mut peer.acked,
                );
                if !values.is_empty() {
                    decoded.push((id, start, values));
                }
            }
            if now >= peer.retry {
                if self.local == self.authority || id == self.authority {
                    peer.pending_send = true;
                    for delivery in peer.forward.values_mut() {
                        delivery.pending_send = true;
                    }
                }
                if self.local == self.authority && !peer.committed {
                    challenges.push(id);
                }
                peer.retry = now.saturating_add(RESEND);
            }
            if now >= peer.probe {
                peer.probe = now.saturating_add(PROBE);
                if !peer.binding() || self.period.is_none_or(|p| self.next < p.join) {
                    continue;
                }
                if peer.shortcut {
                    peer.shortcut_timing.schedule(now);
                }
                if peer.probes.len() >= 32 {
                    peer.probes.pop_front();
                }
                peer.probes.push_back((now, self.next));
                pings.push(id);
            }
        }
        for id in pings {
            self.send_timing(
                id,
                Header::Ping {
                    sent: now,
                    tick: self.next,
                },
            );
        }
        for id in challenges {
            self.check_paths(id);
        }
        for (id, start, values) in decoded {
            self.accepted(id, start, values);
            distribution::receipt(self, id);
        }
        self.retire_records();
    }

    fn seal(&mut self, client: ClientId, reason: Departure) -> Option<wire::Receiver> {
        let mut peer = self.peers.remove(&client)?;
        peer.rx.seal();
        for destination in self.peers.values_mut() {
            destination.forward.remove(&client);
        }
        self.outgoing.retire(client);
        self.retire_records();
        self.results.remove(&client);
        self.events
            .push_back(Event::Disconnected { client, reason });
        Some(peer.rx)
    }

    fn remove(&mut self, client: ClientId, reason: Departure, declared: Option<Tick>) -> bool {
        let Some(peer) = self.peers.get(&client).filter(|p| p.committed) else {
            return false;
        };
        let source = Key {
            id: client,
            serial: peer.serial,
        };
        let first = peer.period.map(|p| p.first);
        if first.is_none() {
            self.wait(source, true);
        }
        self.revise();
        let Some(rx) = self.seal(client, reason) else {
            return false;
        };
        // A mismatch tells us nothing about what other survivors have.
        // Recover their inputs as usual, without waiting for a claimed suffix.
        let is_final = first.is_some() && reason == Departure::Left && declared == Some(rx.until);
        let mut facts = Vec::new();
        if let Err(cause) = self.control.remove(
            Sealed {
                key: source,
                first,
                rx,
            },
            reason,
            is_final,
            self.peers
                .iter()
                .filter_map(|(&id, p)| p.committed.then_some(id)),
            &mut facts,
        ) {
            self.events.fail(cause);
        }
        for fact in facts {
            self.publish(fact);
        }
        true
    }

    fn end(&mut self) {
        self.ended = true;
        self.peers.clear();
        self.updates.clear();
        self.output.records.clear();
        self.outgoing.0.clear();
        self.results.clear();
    }

    /// Stop local play immediately. A guest queues a leave request; the
    /// authority ends the game for everyone. Drain reliable output and give
    /// the transport a chance to finish writes before closing.
    ///
    /// The request counts all assignments already passed to [`Self::apply`],
    /// including delayed inputs still waiting to be sent. Survivors keep only
    /// the consecutive inputs they recover. Late local updates are ignored.
    pub fn leave(&mut self) {
        if self.ended || self.events.failure.is_some() {
            return;
        }
        if self.local == self.authority {
            for id in self
                .peers
                .keys()
                .copied()
                .chain(self.host.iter().flat_map(Host::candidates))
            {
                self.control.terminal(id, Message::End);
            }
            self.events.push_back(Event::SessionEnded);
        } else {
            self.control
                .terminal(self.authority, Message::Leave(self.output.until));
        }
        self.end();
    }

    /// Seal this guest's gameplay route immediately. Keep its control writer
    /// long enough to send the kick notice. Survivors need no reply from it.
    pub fn kick(&mut self, client: ClientId) -> Result<(), KickError> {
        self.events.check().map_err(KickError::SessionFailed)?;
        if self.local != self.authority {
            return Err(KickError::NotAuthority);
        }
        if !self.remove(client, Departure::Kicked, None) {
            return Err(KickError::NotActiveGuest(client));
        }
        self.events.check().map_err(KickError::SessionFailed)
    }

    /// Report loss of a reliable link after delivering all complete messages
    /// that preceded EOF. Gameplay silence alone is not a membership decision.
    pub fn connection_lost(&mut self, id: ClientId) {
        self.control.discard(id);
        if self.ended || self.events.failure.is_some() {
            return;
        }
        if self.local == self.authority {
            if !self.withdraw(id) {
                self.remove(id, Departure::Lost, None);
            }
        } else if id == self.authority {
            self.events.fail(SessionFailure::AuthorityLost);
        }
    }

    /// Transfer one complete message to a writable control link, including
    /// terminal notices for retired gameplay routes. Allow up to 65,535 bytes
    /// plus transport framing. Deliver in order or report link loss.
    pub fn pop_reliable(&mut self, destination: ClientId) -> Option<Vec<u8>> {
        if self.events.failure.is_some() {
            return None;
        }
        if !self.ended {
            self.coordinate();
        }
        if let Some(bytes) = self.control.pop(destination) {
            return Some(bytes);
        }
        if self.ended {
            return None;
        }
        if self.local == self.authority {
            return self.export(destination);
        }
        if destination == self.authority {
            if let Some(bytes) = self.feedback() {
                return Some(bytes);
            }
            let (tick, value) = self.results.get_mut(&self.local)?.pop_first()?;
            return Some(Message::Checksum(tick, value).bytes());
        }
        None
    }

    fn observe_checksum(&mut self, id: ClientId, tick: Tick, value: u128) {
        if self
            .results
            .get(&id)
            .is_some_and(|window| window.contains_key(&tick))
        {
            return;
        }
        if self.local == self.authority {
            for (&other, window) in &self.results {
                if let Some(&previous) = window.get(&tick)
                    && value != previous
                {
                    self.events.push_back(Event::Desync(Desync {
                        tick,
                        first: (other, previous),
                        second: (id, value),
                    }));
                }
            }
        }

        let window = self.results.entry(id).or_default();
        window.insert(tick, value);
        if window.len() > 128 {
            window.pop_first();
        }
    }

    /// Deliver exactly one authenticated, ordered control message. Ignore
    /// traffic from closed routes. A malformed message from a candidate
    /// cancels that preparation. Invalid messages from a participant are
    /// terminal: no retry can safely replace a missing reliable message.
    pub fn receive_reliable(&mut self, id: ClientId, bytes: &[u8]) {
        if self.ended
            || self.events.failure.is_some()
            || (self.local == self.authority
                && !self.peers.contains_key(&id)
                && !self.preparing(id))
            || (self.local != self.authority && id != self.authority)
        {
            return;
        }

        if let Err(cause) = self.process(id, bytes)
            && !self.cancel(id)
        {
            self.events.fail(cause);
        }
    }

    fn process(&mut self, id: ClientId, bytes: &[u8]) -> Result<(), SessionFailure> {
        let invalid = SessionFailure::InvalidControl(id);
        if bytes.len() > 65535 {
            return Err(invalid);
        }
        let (message, rest) = postcard::take_from_bytes::<Message>(bytes).map_err(|_| invalid)?;
        if matches!(message, Message::History) {
            if id != self.authority || bytes.len() > crate::archive::HISTORY_BYTES {
                return Err(invalid);
            }
            let mut data = rest;
            let mut budget = wire::Budget::default();
            let mut parts = Vec::new();
            while !data.is_empty() {
                if parts.len() == crate::archive::HISTORY_PARTS {
                    return Err(invalid);
                }
                let (item, tail) =
                    postcard::take_from_bytes::<Message>(data).map_err(|_| invalid)?;
                let (frame, tail) = match item {
                    Message::Past(key, tick) => {
                        let authority = (key.id == self.authority).then_some(self.authority);
                        let (_, rest) =
                            wire::Run::read(tick, tail, Some(1), authority, &mut budget)
                                .ok_or(invalid)?;
                        tail.split_at(tail.len() - rest.len())
                    }
                    Message::Gone(..) | Message::Through(..) => (&tail[..0], tail),
                    _ => return Err(invalid),
                };
                parts.push((item, frame));
                data = tail;
            }
            if parts.len() < 2 {
                return Err(invalid);
            }
            for (item, frame) in parts {
                self.learn(item, frame).ok_or(invalid)?;
            }
            return Ok(());
        }
        if !rest.is_empty()
            && !matches!(
                message,
                Message::Data(..) | Message::Basis(..) | Message::Past(..) | Message::Tail(..)
            )
        {
            return Err(invalid);
        }

        let mut facts = Vec::new();
        if id == self.authority {
            match message {
                Message::Stop(source, initial, reason, is_final, first) if source.id != id => {
                    let peer = self.peers.get(&source.id).ok_or(invalid)?;
                    if !peer.committed
                        || peer.serial != source.serial
                        || (is_final && (reason != Departure::Left || first.is_none()))
                        || first.is_some_and(|t| t > initial)
                        || (first.is_none() && initial != Tick::ZERO)
                    {
                        return Err(invalid);
                    }

                    // A later announcement can overtake Stop. In that case
                    // defaults are known, but no transmitted input can exist.
                    let period = peer.period;
                    match (first, period) {
                        (_, None) => (),
                        (Some(origin), Some(p)) if origin == p.first => (),
                        (None, Some(p)) if p.announced.is_some() && peer.rx.until == p.first => (),
                        _ => return Err(invalid),
                    }

                    let mut rx = self.seal(source.id, reason).ok_or(invalid)?;
                    if first.is_none() || period.is_none() {
                        // Report in Stop's coordinates. Only the simulation
                        // end uses the absolute origin, once both facts exist.
                        rx.until = first.unwrap_or_default();
                        self.wait(source, first.is_none());
                        if let Some(p) = period {
                            self.resolve(source, Resolution::Announced(p.first));
                        }
                    }
                    if rx.until.0.abs_diff(initial.0) > HISTORY {
                        return Err(invalid);
                    }
                    self.control.stop(
                        id,
                        Sealed {
                            key: source,
                            first,
                            rx,
                        },
                        initial,
                        is_final,
                        &mut facts,
                    )?;
                }
                Message::Data(client, start) => {
                    let value = self.control.download(id, client, start, rest)?;
                    facts.push(NetworkUpdate::inputs(client, start, vec![value]));
                }
                Message::Commit(client, end) => {
                    self.control.commit(id, client, end, &mut facts)?;
                }
                Message::Kicked | Message::End => {
                    self.control.discard(id);
                    self.events
                        .push_back(if matches!(message, Message::Kicked) {
                            Event::Kicked
                        } else {
                            Event::SessionEnded
                        });
                    self.end();
                }
                _ => self.learn(message, rest).ok_or(invalid)?,
            }
        } else if self.preparing(id) {
            if matches!(message, Message::Leave(_)) {
                self.withdraw(id);
            } else {
                self.host
                    .as_mut()
                    .ok_or(invalid)?
                    .response(id, message)
                    .ok_or(invalid)?;
            }
        } else {
            match message {
                Message::Leave(end) => {
                    self.remove(id, Departure::Left, Some(end));
                }
                Message::Data(source, tick) => {
                    self.control.upload(id, source, tick, rest, &mut facts)?;
                    if let Some(host) = &mut self.host {
                        host.archive
                            .capture(source, self.control.captured(source).ok_or(invalid)?);
                    }
                }
                Message::Report(source, until) => {
                    self.control.report(id, source, until).ok_or(invalid)?;
                    self.control.commit_ready(&mut facts)?;
                }
                // A guest cannot settle a snapshot without the authority's inputs.
                Message::Checksum(tick, value)
                    if tick
                        > self.peers[&id]
                            .trial
                            .as_ref()
                            .map_or(Tick::ZERO, |t| t.origin)
                        && tick <= self.peers[&id].sent_until
                        && self
                            .options
                            .checksum_interval
                            .is_some_and(|n| tick.0.is_multiple_of(n.get())) =>
                {
                    self.observe_checksum(id, tick, value)
                }
                _ => return Err(invalid),
            }
        }
        for fact in facts {
            self.publish(fact);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod native_tests;
