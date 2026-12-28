//! Gameplay, reliable control and timers can all make progress during a replay.

use crate::{
    ClientId, Datagram, Departure, Desync, Event, Input, KickError, LocalUpdate, NetworkStats,
    Options, SessionFailure, Tick,
    control::{Control, Message},
    peer::{PROBE, Peer, RESEND},
    rollback::Submission,
    wire::{self, HISTORY, Header, LEAD},
};
use std::{
    collections::{BTreeMap, VecDeque},
    time::Duration,
};

/// Move every update to [`crate::Rollback::advance_tick`] exactly once, in
/// order. These are permanent facts, even when simulation falls behind.
#[derive(Debug)]
#[must_use]
pub enum NetworkUpdate<I> {
    /// Actual inputs starting at `start`, with no gaps or duplicates.
    Inputs {
        client: ClientId,
        start: Tick,
        values: Vec<I>,
    },
    /// The first tick without this client. All earlier inputs precede this update.
    Left { client: ClientId, end: Tick },
}

#[derive(Default)]
struct Replies(VecDeque<Datagram>);

impl Replies {
    fn push_back(&mut self, packet: Datagram) {
        if self.0.len() < 4096 {
            self.0.push_back(packet);
        }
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
/// to the authority. Every pair exchanges gameplay datagrams independently.
/// Service both channels and timers even when no simulation ticks are due.
pub struct Network<I> {
    local: ClientId,
    authority: ClientId,
    options: Options,
    peers: BTreeMap<ClientId, Peer>,
    /// Completed simulation time for probes. Delay can put output.until ahead.
    next: Tick,
    output: wire::Output,
    outgoing: Replies,
    packets: VecDeque<(ClientId, Tick, Vec<u8>)>,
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
        local: ClientId,
        authority: ClientId,
        clients: impl Iterator<Item = ClientId>,
        options: Options,
    ) -> Self {
        Self {
            local,
            authority,
            options,
            peers: clients
                .filter(|&id| id != local)
                .map(|id| (id, Peer::default()))
                .collect(),
            next: Tick::ZERO,
            output: wire::Output::default(),
            outgoing: Replies::default(),
            packets: VecDeque::new(),
            control: Control::default(),
            updates: Vec::new(),
            results: BTreeMap::new(),
            events: Events::default(),
            ended: false,
        }
    }

    /// Drain completely. Move the values into an ordered inbox if rollback
    /// runs elsewhere. A newer measurement may replace an old measurement,
    /// but each input and each final stream end must reach the game.
    pub fn drain_updates(&mut self) -> impl Iterator<Item = NetworkUpdate<I>> {
        if self.events.failure.is_some() {
            self.updates.clear();
        }
        self.updates.drain(..)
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

                // Each input from B carries a receipt for the prefix used to
                // produce it. With our newest receipt at n, we have at most
                // n + LEAD inputs from B and can assign at most LEAD more.
                if start != self.output.until
                    || self
                        .peers
                        .values()
                        .any(|peer| end - peer.acked > i64::from(HISTORY))
                {
                    self.events.fail(SessionFailure::InvalidHandoff);
                    return;
                }

                self.output.until = end;
                if !self.peers.is_empty() {
                    self.output
                        .records
                        .extend(start.ticks_until(end).zip(records));
                    for peer in self.peers.values_mut() {
                        peer.pending_send = true;
                    }
                }
            }
            Submission::Progress { next, checksums } => {
                if next < self.next || next > self.output.until {
                    self.events.fail(SessionFailure::InvalidHandoff);
                    return;
                }
                self.next = next;
                for (tick, value) in checksums {
                    self.observe_checksum(self.local, tick, value);
                }
            }
        }
    }

    fn retire_records(&mut self) {
        let ack = self
            .peers
            .values()
            .map(|peer| peer.acked)
            .min()
            .unwrap_or(self.output.until);
        while self
            .output
            .records
            .first_key_value()
            .is_some_and(|(&tick, _)| tick < ack)
        {
            self.output.records.pop_first();
        }
    }

    /// Current live gameplay measurements. A sealed route has no stats even
    /// when the last controls from that client have yet to be simulated.
    pub fn network_stats(&self, id: ClientId) -> Option<NetworkStats> {
        let peer = self.peers.get(&id)?;
        Some(NetworkStats {
            received_until: peer.rx.until,
            acked_until: peer.acked,
            unacked_inputs: self.output.until.0 - peer.acked.0,
            ..peer.stats
        })
    }

    /// A positive value estimates how many simulation ticks this machine is
    /// ahead of the slowest peer. Until a peer answers a timing probe, the
    /// session returns zero.
    pub fn tick_advantage(&self) -> f64 {
        self.peers
            .values()
            .filter(|p| p.stats.round_trip.is_some())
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

        if let Some(reply) = self.outgoing.0.pop_front() {
            return Some(reply);
        }

        loop {
            if let Some((destination, end, bytes)) = self.packets.pop_front() {
                let peer = self.peers.get_mut(&destination)?;
                peer.sent_until = peer.sent_until.max(end);
                return Some(Datagram { destination, bytes });
            }

            let (&id, peer) = self.peers.iter_mut().find(|(_, p)| p.pending_send)?;
            peer.pending_send = false;

            self.output.packets(
                peer.acked,
                peer.rx.until,
                self.options.target_bytes,
                |end, bytes| self.packets.push_back((id, end, bytes)),
            );
        }
    }

    /// Pass the actual sender's ID and the time the packet arrived. If a relay
    /// forwarded it, identify the original sender. The application must check
    /// that the packet belongs to this session and that the sender is genuine.
    ///
    /// The session ignores malformed packets, unknown senders and inputs too
    /// far ahead to store. It checks the size and structure of repeated inputs
    /// without needing to reconstruct old values. Check [`Self::pop_event`]
    /// after each group of arrivals, even while the game is busy.
    ///
    /// Returns `true` if this packet counted as contact. We update
    /// [`NetworkStats::last_received`] to `now` or keep the later timestamp.
    /// Supply absolute time on your monotonic clock. Two arrivals can have
    /// the same time. A duplicate receipt counts even if nothing advances.
    /// Inputs buffered beyond a gap return `false`: we cannot decode them
    /// yet. Decoding them later does not count as another arrival.
    pub fn receive_datagram(&mut self, now: Duration, id: ClientId, data: &[u8]) -> bool {
        if self.ended || self.events.failure.is_some() || data.len() > self.options.max_bytes {
            return false;
        }

        let Some(peer) = self.peers.get_mut(&id) else {
            return false;
        };
        let Ok((header, rest)) = postcard::take_from_bytes::<Header>(data) else {
            return false;
        };

        let mut reply = None;
        match header {
            Header::Inputs { start, ack } if ack <= peer.sent_until => {
                // While this route is live, our peer needs our inputs too.
                // Even if rollback stops consuming updates, it cannot assign
                // more than LEAD inputs beyond what we have assigned.
                let first = peer.rx.until;
                let Some(values) = peer.rx.accept::<I>(
                    start,
                    rest,
                    self.output.until.window_end(LEAD),
                    ack,
                    &mut peer.acked,
                ) else {
                    return false;
                };
                if !values.is_empty() {
                    self.updates.push(NetworkUpdate::Inputs {
                        client: id,
                        start: first,
                        values,
                    });
                }
                reply = Some(Header::Ack(peer.rx.until));
            }
            _ if !rest.is_empty() => return false,
            Header::Ack(ack) if ack <= peer.sent_until => peer.acked = peer.acked.max(ack),
            Header::Ping { sent, tick } if tick.0.abs_diff(self.next.0) <= HISTORY => {
                reply = Some(Header::Pong {
                    sent,
                    tick,
                    remote: self.next,
                });
            }
            Header::Pong { sent, tick, remote }
                if peer.observe(sent, now, tick, remote, self.next) => {}
            _ => return false,
        }

        if let Some(packet) = reply {
            self.outgoing.push_back(Datagram {
                destination: id,
                bytes: packet.bytes(),
            });
        }
        peer.stats.last_received = peer.stats.last_received.max(Some(now));
        self.retire_records();
        true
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
                    peer.probe.min(peer.retry)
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
        for (&id, peer) in &mut self.peers {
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
                    self.updates.push(NetworkUpdate::Inputs {
                        client: id,
                        start,
                        values,
                    });
                    self.outgoing.push_back(Datagram {
                        destination: id,
                        bytes: Header::Ack(peer.rx.until).bytes(),
                    });
                }
            }

            if now >= peer.retry {
                peer.pending_send = true;
                peer.retry = now.saturating_add(RESEND);
            }

            if now >= peer.probe {
                if peer.probes.len() >= 32 {
                    peer.probes.pop_front();
                }
                peer.probes.push_back((now, self.next));
                let bytes = Header::Ping {
                    sent: now,
                    tick: self.next,
                }
                .bytes();
                self.outgoing.push_back(Datagram {
                    destination: id,
                    bytes,
                });
                peer.probe = now.saturating_add(PROBE);
            }
        }
        self.retire_records();
    }

    fn seal(&mut self, client: ClientId, reason: Departure) -> Option<wire::Receiver> {
        let mut peer = self.peers.remove(&client)?;
        peer.rx.seal();
        self.packets.retain(|(id, _, _)| *id != client);
        self.outgoing
            .0
            .retain(|packet| packet.destination != client);
        self.retire_records();
        self.results.remove(&client);
        self.events
            .push_back(Event::Disconnected { client, reason });
        Some(peer.rx)
    }

    fn remove(&mut self, client: ClientId, reason: Departure, declared: Option<Tick>) -> bool {
        let Some(rx) = self.seal(client, reason) else {
            return false;
        };
        // A mismatch tells us nothing about what other survivors have.
        // Recover their inputs as usual, without waiting for a claimed suffix.
        let is_final = reason == Departure::Left && declared == Some(rx.until);
        if let Err(cause) = self.control.remove(
            client,
            rx,
            reason,
            is_final,
            self.peers.keys().copied(),
            &mut self.updates,
        ) {
            self.events.fail(cause);
        }
        true
    }

    fn end(&mut self) {
        self.ended = true;
        self.peers.clear();
        self.updates.clear();
        self.output.records.clear();
        self.packets.clear();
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
            for &id in self.peers.keys() {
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
            self.remove(id, Departure::Lost, None);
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
        if let Some(bytes) = self.control.pop(destination) {
            return Some(bytes);
        }
        if self.local != self.authority && destination == self.authority {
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
    /// traffic from closed routes. Invalid messages on a live control link
    /// are terminal: no retry can safely replace a missing reliable message.
    pub fn receive_reliable(&mut self, id: ClientId, bytes: &[u8]) {
        if self.ended
            || self.events.failure.is_some()
            || !self.peers.contains_key(&id)
            || (self.local != self.authority && id != self.authority)
        {
            return;
        }

        if let Err(cause) = self.process(id, bytes) {
            self.events.fail(cause);
        }
    }

    fn process(&mut self, id: ClientId, bytes: &[u8]) -> Result<(), SessionFailure> {
        let invalid = SessionFailure::InvalidControl(id);
        if bytes.len() > 65535 {
            return Err(invalid);
        }
        let (message, rest) = postcard::take_from_bytes::<Message>(bytes).map_err(|_| invalid)?;
        if !rest.is_empty() && !matches!(message, Message::Data(..)) {
            return Err(invalid);
        }

        if id == self.authority {
            match message {
                Message::Stop(source, initial, reason, is_final) if source != id => {
                    let peer = self.peers.get(&source).ok_or(invalid)?;
                    if (is_final && reason != Departure::Left)
                        || peer.rx.until.0.abs_diff(initial.0) > HISTORY
                    {
                        return Err(invalid);
                    }

                    let rx = self.seal(source, reason).ok_or(invalid)?;
                    self.control
                        .stop(id, source, initial, is_final, rx, &mut self.updates)?;
                }
                Message::Data(client, start) => {
                    let value = self.control.download(id, client, start, rest)?;
                    self.updates.push(NetworkUpdate::Inputs {
                        client,
                        start,
                        values: vec![value],
                    });
                }
                Message::Commit(client, end) => {
                    self.control.commit(id, client, end, &mut self.updates)?;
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
                _ => return Err(invalid),
            }
        } else {
            match message {
                Message::Leave(end) => {
                    self.remove(id, Departure::Left, Some(end));
                }
                Message::Data(source, tick) => {
                    self.control
                        .upload(id, source, tick, rest, &mut self.updates)?
                }
                Message::Report(source, until) => {
                    self.control.report(id, source, until).ok_or(invalid)?;
                    self.control.commit_ready(&mut self.updates)?;
                }
                // A guest cannot settle a snapshot without the authority's inputs.
                Message::Checksum(tick, value)
                    if tick > Tick::ZERO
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
        Ok(())
    }
}

#[cfg(test)]
mod tests;
