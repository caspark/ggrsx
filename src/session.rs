//! Each machine schedules its own simulation and exchanges inputs with all peers.

use crate::{
    AdvanceError, ChecksumError, ClientId, ClientInput, Datagram, Event, Input, InvalidInputDelay,
    MembershipChange, NetworkStats, NotActivePeer, Options, SessionCreationError, SessionFailure,
    SimulationBatch, SimulationStep, Tick, TickExhausted, TickInputs,
    peer::{PROBE, Peer, RESEND},
    wire::{self, Header, WINDOW},
};
use std::{
    collections::{BTreeMap, VecDeque},
    time::Duration,
};

// Sampling may fail before encoding, when a delayed tick cannot be represented.
#[derive(Debug, Clone, Copy)]
enum SampleError {
    TickExhausted,
    Encoding(wire::EncodingError),
}

impl SampleError {
    fn failure(self) -> SessionFailure {
        match self {
            Self::TickExhausted => SessionFailure::TickExhausted,
            Self::Encoding(wire::EncodingError::InputSerializationFailed) => {
                SessionFailure::InputSerializationFailed
            }
            Self::Encoding(wire::EncodingError::InputTooLarge) => SessionFailure::InputTooLarge,
        }
    }
}

/// A stream belongs to one machine. A missing input can delay the game or
/// require a prediction, but the prediction never becomes a real input here.
#[derive(Default)]
struct Stream<I> {
    /// We keep recent and future inputs, plus the last real input for prediction.
    actual: BTreeMap<Tick, I>,
    /// This is the first tick for which we have no real input.
    until: Tick,
    /// The client leaves at this tick. `None` means it is still playing.
    left: Option<Tick>,
    /// We reuse one prediction until a new input arrives and clears it.
    prediction: Option<I>,
}

impl<I: Input> Stream<I> {
    fn accept(&mut self, values: Vec<(Tick, I)>, until: Tick) {
        if !values.is_empty() {
            self.prediction = None;
        }
        self.actual.extend(values);
        self.until = until;
    }

    fn at(&mut self, tick: Tick) -> Option<I> {
        if tick < self.until {
            return self.actual.get(&tick).cloned();
        }

        let value = self.prediction.get_or_insert_with(|| {
            self.actual
                .last_key_value()
                .map(|(_, last)| last.predict())
                .unwrap_or_default()
        });
        Some(value.clone())
    }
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
    fn fail(&mut self, failure: SessionFailure) -> SessionFailure {
        *self.failure.get_or_insert(failure)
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

/// A session decides which inputs the application should simulate next. It keeps
/// the inputs needed to correct a prediction, but the application saves and
/// restores the game itself. Each machine runs its own session.
///
/// For example, if `next_tick()` is 10 and `confirmed_until()` is 8, the
/// session has asked the game to simulate through tick 9. It may still need
/// to correct ticks 8 and 9, even while a worker is running them.
///
/// Finish one batch and submit its requested checksums before asking for another.
/// While the game runs that batch, keep handling incoming packets and timers.
/// After each group of updates, check for events and send the outgoing datagrams.
/// The session drops additional control packets if 4,096 are waiting. If the
/// event queue fills to the same limit, the next event stops the session rather
/// than letting the game miss a departure or a checksum disagreement.
pub struct Session<I> {
    /// This ID represents everyone playing on this machine.
    local: ClientId,
    /// These settings stay fixed for the whole session.
    options: Options,
    /// We keep each starting client’s inputs, even after departure, so earlier
    /// ticks can still be replayed.
    streams: BTreeMap<ClientId, Stream<I>>,
    /// Only remote clients we still exchange packets with have an entry here.
    peers: BTreeMap<ClientId, Peer>,
    /// We keep one encoded copy of each input until every peer acknowledges it.
    output: wire::Output,
    /// We send receipts, probes and other small messages before input packets.
    outgoing: Replies,
    /// Each waiting input packet records its destination, the tick just past its
    /// last input and the bytes to send.
    packets: VecDeque<(ClientId, Tick, Vec<u8>)>,
    /// The game reads connection notices, checksum mismatches and failures here.
    events: Events,
    /// The application requested this many ticks of input delay.
    target: u32,
    /// We currently delay local inputs by this many ticks.
    delay: u32,
    /// We already sampled `next`. A retry must not consume another button press.
    sampled: bool,
    /// This is the first input tick we have not yet given the game to simulate.
    next: Tick,
    /// Inputs before this tick will not change, even if the game replays them.
    confirmed: Tick,
    /// We keep the inputs and roster we gave the game for recent ticks, including
    /// predictions we may need to correct.
    history: BTreeMap<Tick, TickInputs<I>>,
    /// The game submits a checksum for each requested snapshot and replaces it
    /// after a correction.
    checksums: BTreeMap<Tick, u128>,
    /// Each outstanding snapshot maps to its expected replay checksum, or `None`
    /// if the result need not match an earlier one.
    requested: BTreeMap<Tick, Option<u128>>,
    /// We checked snapshots up to and including this one for checksums to send.
    published: Tick,
}

impl<I: Input> Session<I> {
    /// Register each machine once, after the application has established its
    /// connections. Pass no remote IDs to play offline.
    pub fn new(
        local: ClientId,
        remotes: impl IntoIterator<Item = ClientId>,
        options: Options,
    ) -> Result<Self, SessionCreationError> {
        if options.max_prediction >= WINDOW {
            return Err(SessionCreationError::PredictionWindowTooLarge(
                options.max_prediction,
            ));
        }
        if options.target_bytes < 64
            || options.target_bytes > options.max_bytes
            || options.max_bytes > 65535
        {
            return Err(SessionCreationError::InvalidPacketLimits {
                target_bytes: options.target_bytes,
                max_bytes: options.max_bytes,
            });
        }
        if options.disconnect_timeout <= PROBE * 2 {
            return Err(SessionCreationError::DisconnectTimeoutTooShort(
                options.disconnect_timeout,
            ));
        }

        let mut streams = BTreeMap::from([(local, Stream::default())]);
        let mut peers = BTreeMap::new();
        for id in remotes {
            if streams.insert(id, Stream::default()).is_some() {
                return Err(SessionCreationError::DuplicateClient(id));
            }
            peers.insert(id, Peer::default());
        }

        Ok(Self {
            local,
            options,
            streams,
            peers,
            output: Default::default(),
            outgoing: Default::default(),
            packets: Default::default(),
            events: Default::default(),
            target: 0,
            delay: 0,
            sampled: false,
            next: Tick(0),
            confirmed: Tick(0),
            history: Default::default(),
            checksums: Default::default(),
            requested: Default::default(),
            published: Tick(0),
        })
    }

    /// This is the next new input tick the game will simulate. If a worker is
    /// still running a batch, this already includes the work we gave it.
    pub fn next_tick(&self) -> Tick {
        self.next
    }

    /// Every active client has supplied real inputs for all ticks before this
    /// one. With input delay, the clients may already have sent controls for
    /// future ticks. An input can also be known but not yet confirmed if the
    /// game still needs to correct a prediction.
    pub fn inputs_known_until(&self) -> Tick {
        self.streams
            .values()
            .filter(|s| s.left.is_none())
            .map(|s| s.until)
            .min()
            .unwrap_or(self.next)
    }

    /// After applying the latest batch, the game can commit effects for inputs
    /// before this tick. A return value of 8 covers inputs 0 through 7 and the
    /// resulting snapshot 8. Input 8 can still change.
    pub fn confirmed_until(&self) -> Tick {
        self.confirmed
    }

    /// After running the latest batch, the game can discard snapshots before
    /// this tick. For example, if all ten inputs are confirmed but the game
    /// replays the last two ticks on every advance, it still needs snapshot 8.
    pub fn earliest_replay_tick(&self) -> Tick {
        self.confirmed
            .min(self.next.history_start(self.options.sync_test.distance()))
    }

    pub fn options(&self) -> Options {
        self.options
    }

    /// This returns true if the session started without remote clients. Losing
    /// all peers later does not turn an online session into an offline one.
    pub fn started_offline(&self) -> bool {
        self.streams.len() == 1
    }

    /// The game may need to replay up to this many ticks. It needs a snapshot
    /// for each of them in addition to its current state.
    pub fn rollback_window(&self) -> usize {
        self.options
            .max_prediction
            .max(self.options.sync_test.distance()) as usize
    }

    /// Keep this many snapshots, including the current one. For example, to
    /// replay the last two ticks when the game has reached snapshot 10,
    /// keep snapshots 8, 9 and 10.
    pub fn required_snapshot_count(&self) -> usize {
        self.rollback_window() + 1
    }

    /// Look up the controls assigned to one local tick, including any padding.
    /// The result is `None` if the tick has not been assigned or the session
    /// has already discarded the input. It keeps the last `rollback_window()`
    /// ticks, with a minimum of one, and all assigned future inputs.
    pub fn local_input(&self, tick: Tick) -> Option<&I> {
        self.streams[&self.local].actual.get(&tick)
    }

    /// Borrow the local inputs the session still holds, starting at `since`
    /// if available. They arrive in tick order and include controls already
    /// assigned to future ticks.
    pub fn local_inputs_since(&self, since: Tick) -> impl Iterator<Item = (Tick, &I)> {
        self.streams[&self.local]
            .actual
            .range(since..)
            .map(|(&tick, input)| (tick, input))
    }

    /// This is the delay, in ticks, that the session currently applies to local
    /// controls. It can take several samples to reach a lower target.
    pub fn effective_input_delay(&self) -> u32 {
        self.delay
    }

    /// This is the most recent valid delay the application requested. It can
    /// differ from the current delay while the game waits for a fresh sample
    /// it can safely skip.
    pub fn target_input_delay(&self) -> u32 {
        self.target
    }

    /// Request a delay of 0 to 127 ticks. Before the first sample, the new
    /// delay takes effect immediately. Later requests apply to the next fresh
    /// sample. Retrying a stalled tick does not count as a new sample.
    ///
    /// An increase fills the gap with real inputs using [`Input::pad`]. A
    /// reduction skips one fresh sample at a time, only when [`Input::can_skip`]
    /// allows it. If every sample matters, the delay can stay above the target
    /// indefinitely. An invalid request leaves both delays unchanged.
    pub fn set_target_input_delay(&mut self, ticks: u32) -> Result<(), InvalidInputDelay> {
        if ticks >= WINDOW {
            return Err(InvalidInputDelay(ticks));
        }

        self.target = ticks;
        if self.output.until == Tick(0) {
            self.delay = ticks;
        }
        Ok(())
    }

    fn request_checksum(&mut self, snapshot: Tick, unchanged: Tick) -> bool {
        let verify = self.options.sync_test.verifies();
        if verify
            || self
                .options
                .checksum_interval
                .is_some_and(|n| snapshot.0.is_multiple_of(n.get()))
        {
            let previous = if verify && snapshot <= unchanged {
                self.checksums.get(&snapshot).copied()
            } else {
                None
            };
            self.requested.insert(snapshot, previous);
            true
        } else {
            false
        }
    }

    /// Submit the checksum for each requested snapshot once before advancing
    /// again. If you supply the wrong tick, the session still expects the same
    /// results. If replaying unchanged inputs produced a different checksum,
    /// the session stops.
    pub fn submit_checksum(&mut self, tick: Tick, value: u128) -> Result<(), ChecksumError> {
        self.events.check().map_err(ChecksumError::SessionFailed)?;
        let expected = self
            .requested
            .remove(&tick)
            .ok_or(ChecksumError::UnexpectedChecksum(tick))?;
        if expected.is_some_and(|old| old != value) {
            let cause = self.events.fail(SessionFailure::ReplayMismatch(tick));
            return Err(ChecksumError::SessionFailed(cause));
        }

        self.checksums.insert(tick, value);
        Ok(())
    }

    fn sample(&mut self, input: I) -> Result<(), SampleError> {
        self.sampled = true;
        let local = self.streams.get_mut(&self.local).unwrap();
        let previous = local.actual.last_key_value().map(|(_, v)| v);
        if self.target < self.delay && previous.is_some_and(|prev| input.can_skip(prev)) {
            self.delay -= 1;
            return Ok(());
        }

        let delay = self.delay.max(self.target);
        let assigned = self
            .next
            .checked_add(delay)
            .map_err(|TickExhausted| SampleError::TickExhausted)?;
        let until = assigned
            .checked_add(1)
            .map_err(|TickExhausted| SampleError::TickExhausted)?;
        let pad = (assigned > local.until).then(|| previous.map(Input::pad).unwrap_or_default());
        let padding = local
            .until
            .ticks_until(assigned)
            .map(|tick| (tick, pad.as_ref().unwrap().clone()));
        let additions: Vec<_> = padding.chain(std::iter::once((assigned, input))).collect();

        // Encode the whole group before accepting any padding. If the actual
        // sample is too large, no peer should receive just the padding.
        if !self.peers.is_empty() {
            self.output
                .append(&additions, self.options.max_bytes)
                .map_err(SampleError::Encoding)?;
        }

        local.actual.extend(additions);
        self.delay = delay;
        local.until = until;
        self.output.until = until;
        Ok(())
    }

    fn inputs(&mut self, tick: Tick) -> Option<TickInputs<I>> {
        let mut clients = Vec::with_capacity(self.streams.len());
        let mut membership_changes = Vec::new();
        for (&client, stream) in &mut self.streams {
            if stream.left == Some(tick) {
                membership_changes.push(MembershipChange::Left(client));
            }
            if stream.left.is_some_and(|end| tick >= end) {
                continue;
            }
            clients.push(ClientInput {
                client,
                input: stream.at(tick)?,
            });
        }
        Some(TickInputs {
            clients,
            membership_changes,
        })
    }

    fn collect_once(&mut self, collect: impl FnOnce() -> I) -> Result<(), SampleError> {
        let ack = self
            .peers
            .values()
            .map(|p| p.acked)
            .min()
            .unwrap_or(self.output.until);

        self.output.records.retain(|&t, _| t >= ack);

        if !self.sampled && self.next.0.saturating_sub(ack.0) + self.target.max(self.delay) < WINDOW
        {
            self.sample(collect())?;

            // Even when we skip a sample, peers may still need earlier inputs.
            // If a retry is already due, one copy of those inputs is enough.
            for peer in self.peers.values_mut() {
                peer.pending_send = true;
            }
        }
        Ok(())
    }

    fn earliest_correction(&self) -> Option<Tick> {
        // If we predicted ticks 8 and 9 and only tick 8 arrived, compare
        // tick 8. A new guess for tick 9 is not evidence that we got it wrong.
        self.history
            .range(self.confirmed..)
            .find_map(|(&tick, old)| {
                old.clients
                    .iter()
                    .any(|v| {
                        let s = &self.streams[&v.client];
                        s.left.is_some_and(|end| tick >= end)
                            || s.actual.get(&tick).is_some_and(|actual| actual != &v.input)
                    })
                    .then_some(tick)
            })
    }

    /// Ask the game to run any corrections and at most one new tick. Apply
    /// all steps in the returned batch before calling this again. If the batch
    /// only corrects earlier ticks, the simulation clock should not advance.
    ///
    /// The session calls `collect` once when it needs fresh controls. It may
    /// already have called it when `Ok(None)` tells you to wait. A retry for
    /// the same tick will not consume another sample. If 128 inputs are still
    /// waiting for a peer's receipt, the session can stall before collection.
    ///
    /// If a checksum is missing, submit it and retry. A [`SessionFailure`]
    /// ends play. Even if `collect` has already run, the session never sends
    /// part of a sample that it could not encode.
    pub fn advance_tick(
        &mut self,
        collect: impl FnOnce() -> I,
    ) -> Result<Option<SimulationBatch<I>>, AdvanceError> {
        self.events.check().map_err(AdvanceError::SessionFailed)?;
        if let Some((&tick, _)) = self.requested.first_key_value() {
            return Err(AdvanceError::MissingChecksum(tick));
        }

        self.publish_checksums();
        self.events.check().map_err(AdvanceError::SessionFailed)?;
        if let Err(error) = self.collect_once(collect) {
            let cause = self.events.fail(error.failure());
            return Err(AdvanceError::SessionFailed(cause));
        }

        let known = self.inputs_known_until();
        let correction = self.earliest_correction();

        let advance = self.sampled && self.next < known.window_end(self.options.max_prediction);
        if !advance && correction.is_none() {
            self.confirmed = self.next.min(known);

            self.publish_checksums();
            self.events.check().map_err(AdvanceError::SessionFailed)?;
            return Ok(None);
        }

        let end = self
            .next
            .checked_add(u32::from(advance))
            .map_err(|TickExhausted| {
                AdvanceError::SessionFailed(self.events.fail(SessionFailure::TickExhausted))
            })?;
        let unchanged = correction.unwrap_or(self.next);
        let start = unchanged.min(self.next.history_start(self.options.sync_test.distance()));

        let mut steps = Vec::with_capacity(start.ticks_until(end).len());

        for tick in start.ticks_until(end) {
            let inputs = if tick < unchanged {
                self.history.get(&tick).cloned()
            } else {
                self.inputs(tick)
            }
            .ok_or_else(|| {
                AdvanceError::SessionFailed(
                    self.events.fail(SessionFailure::HistoryUnavailable(tick)),
                )
            })?;

            self.history.insert(tick, inputs.clone());

            // We already checked that `end` fits, and `tick` is less than `end`.
            let snapshot_tick = Tick(tick.0 + 1);
            steps.push(SimulationStep {
                snapshot_tick,
                inputs,
                needs_checksum: self.request_checksum(snapshot_tick, unchanged),
            });
        }

        if advance {
            self.sampled = false;
        }

        self.next = end;
        self.confirmed = known.min(end);

        let oldest = end.history_start(self.rollback_window().max(1) as u32);
        self.history.retain(|&t, _| t >= oldest);
        for stream in self.streams.values_mut() {
            stream
                .actual
                .retain(|&t, _| t >= oldest || t.0 + 1 == stream.until.0);
        }

        Ok(Some(SimulationBatch { start, steps }))
    }

    /// Look up a connected peer's measurements. Local, unknown and departed
    /// clients have no entry.
    pub fn network_stats(&self, id: ClientId) -> Option<NetworkStats> {
        let p = self.peers.get(&id)?;
        Some(NetworkStats {
            unacked_inputs: self.output.until.0 - p.acked.0,
            ..p.stats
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
    pub fn pop_outgoing(&mut self) -> Option<Datagram> {
        if self.events.failure.is_some() {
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
    /// without needing to reconstruct old values. Check [`Session::pop_event`]
    /// after each group of arrivals, even while the game is busy. For example,
    /// a report that a peer left before an already confirmed tick stops play.
    pub fn receive(&mut self, now: Duration, id: ClientId, data: &[u8]) {
        if self.events.failure.is_some() || data.len() > self.options.max_bytes {
            return;
        }
        let Some(peer) = self.peers.get_mut(&id) else {
            return;
        };
        let Ok((header, rest)) = postcard::take_from_bytes::<Header>(data) else {
            return;
        };

        let mut reply = None;

        match header {
            Header::Inputs { start, ack } if ack <= peer.sent_until => {
                let Some(values) = peer
                    .rx
                    .accept::<I>(start, rest, self.next.window_end(WINDOW))
                else {
                    return;
                };

                let stream = self.streams.get_mut(&id).unwrap();
                stream.accept(values, peer.rx.until);
                peer.acked = peer.acked.max(ack);
                reply = Some(Header::Ack(stream.until));
            }
            _ if !rest.is_empty() => return,
            Header::Checksum { tick, value }
                if tick != Tick(0)
                    && tick.0.abs_diff(self.next.0) <= 2 * WINDOW
                    && self
                        .options
                        .checksum_interval
                        .is_some_and(|n| tick.0.is_multiple_of(n.get())) =>
            {
                peer.checksums.entry(tick).or_insert(value);
            }
            Header::Departure { client, until }
                if client != self.local && client != id && self.streams.contains_key(&client) =>
            {
                self.report_departure(client, until);
                return;
            }
            Header::Ack(ack) if ack <= peer.sent_until => peer.acked = peer.acked.max(ack),
            Header::Ping { sent, tick } if tick.0.abs_diff(self.next.0) <= 2 * WINDOW => {
                reply = Some(Header::Pong {
                    sent,
                    tick,
                    remote: self.next,
                })
            }
            Header::Pong { sent, tick, remote } => {
                if !peer.observe(
                    sent,
                    now,
                    tick,
                    remote,
                    self.next,
                    self.options.disconnect_timeout,
                ) {
                    return;
                }
            }
            _ => return,
        }

        if let Some(packet) = reply {
            self.outgoing.push_back(Datagram {
                destination: id,
                bytes: packet.bytes(),
            });
        }

        if peer.interrupted {
            self.events.push_back(Event::Resumed(id));
            peer.interrupted = false;
        }
        peer.last_seen = Some(now);
    }

    // Wait until the game has returned every result from the previous batch.
    // A peer can send a checksum before we have received all the inputs that
    // produced it, so only compare snapshots we have confirmed locally.
    fn publish_checksums(&mut self) {
        // A late peer report can refer to a snapshot up to 256 ticks behind
        // us. A longer replay window also needs its older local results.
        let oldest = self
            .next
            .history_start((self.rollback_window() as u32).max(2 * WINDOW));
        self.checksums.retain(|&tick, _| tick >= oldest);

        let Some(interval) = self.options.checksum_interval else {
            return;
        };

        for (&client, peer) in &mut self.peers {
            for (&tick, &value) in self.checksums.range((
                std::ops::Bound::Excluded(self.published),
                std::ops::Bound::Included(self.confirmed),
            )) {
                if tick.0.is_multiple_of(interval.get()) {
                    self.outgoing.push_back(Datagram {
                        destination: client,
                        bytes: Header::Checksum { tick, value }.bytes(),
                    });
                }
            }

            while let Some((&tick, &remote)) = peer.checksums.first_key_value() {
                if tick > self.confirmed {
                    break;
                }
                peer.checksums.pop_first();
                if let Some(&local) = self.checksums.get(&tick)
                    && local != remote
                {
                    self.events.push_back(Event::Desync {
                        client,
                        tick,
                        local,
                        remote,
                    });
                }
            }
        }
        self.published = self.confirmed;
    }

    /// Stop accepting inputs from this peer. The peer still contributes all
    /// consecutive inputs received so far, including those for future ticks.
    /// Local, unknown and departed IDs return [`NotActivePeer`] without changes.
    ///
    /// Every peer can report a departure. Clients repeat the report every
    /// 250 ms. The application decides who can kick a player and when to close
    /// a network route.
    pub fn disconnect(&mut self, id: ClientId) -> Result<(), NotActivePeer> {
        if !self.peers.contains_key(&id) {
            return Err(NotActivePeer { client: id });
        }

        // We could not have confirmed a tick without this active peer's input.
        self.depart(id, self.streams[&id].until);
        Ok(())
    }

    fn report_departure(&mut self, id: ClientId, reported: Tick) {
        let stream = &self.streams[&id];
        let until = stream.until.min(reported);
        if stream.left.is_some_and(|old| old <= until) {
            return;
        }

        // Another machine may have missed inputs we already confirmed. The
        // game may have played their sounds or discarded the saved state.
        if until < self.confirmed {
            self.events.fail(SessionFailure::HistoryUnavailable(until));
            return;
        }
        self.depart(id, until);
    }

    fn depart(&mut self, id: ClientId, until: Tick) {
        self.streams.get_mut(&id).unwrap().left = Some(until);
        if self.peers.remove(&id).is_some() {
            self.events.push_back(Event::Disconnected(id));
        }

        self.packets.retain(|(dest, _, _)| *dest != id);
        self.outgoing.0.retain(|d| d.destination != id);
        for &destination in self.peers.keys() {
            self.outgoing.push_back(Datagram {
                destination,
                bytes: Header::Departure { client: id, until }.bytes(),
            });
        }
    }

    /// This is the next deadline on the clock you use for [`Session::receive`],
    /// not a delay to add to the current time. A deadline in the past means
    /// work is ready now. There is no deadline after failure or when there are
    /// no remote clients left.
    pub fn next_timeout(&self) -> Option<Duration> {
        if self.events.failure.is_some() {
            return None;
        }

        self.peers
            .values()
            .map(|peer| {
                if peer.rx.ready() {
                    return Duration::ZERO;
                }

                let deadline = peer
                    .last_seen
                    .map(|last| {
                        last.saturating_add(if peer.interrupted {
                            self.options.disconnect_timeout
                        } else {
                            self.options.disconnect_timeout / 2
                        })
                    })
                    .unwrap_or_default();
                deadline.min(peer.probe).min(peer.retry)
            })
            .min()
    }

    /// Use elapsed time from the same starting point as [`Session::receive`].
    /// If a packet arrives exactly at a deadline, deliver it first so that an
    /// active peer does not time out. Choose a recent starting point because
    /// deadlines cannot advance past `Duration::MAX`.
    pub fn handle_timeout(&mut self, now: Duration) {
        if self.events.failure.is_some() {
            return;
        }

        let mut lost = Vec::new();

        for (&id, peer) in &mut self.peers {
            let last = *peer.last_seen.get_or_insert(now);
            if now.saturating_sub(last) >= self.options.disconnect_timeout {
                lost.push(id);
                continue;
            }
            if now.saturating_sub(last) >= self.options.disconnect_timeout / 2 && !peer.interrupted
            {
                self.events.push_back(Event::Interrupted {
                    client: id,
                    deadline: last.saturating_add(self.options.disconnect_timeout),
                });
                peer.interrupted = true;
            }

            if peer.rx.ready() {
                let mut accepted = Vec::new();
                peer.rx.resume(wire::MAX_DECODED, &mut accepted);
                if !accepted.is_empty() {
                    let stream = self.streams.get_mut(&id).unwrap();
                    stream.accept(accepted, peer.rx.until);
                    self.outgoing.push_back(Datagram {
                        destination: id,
                        bytes: Header::Ack(stream.until).bytes(),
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

                // Each remaining client tells the others when a peer left.
                // Repeat the report because the first datagram can get lost.
                for (&client, stream) in &self.streams {
                    if let Some(until) = stream.left {
                        self.outgoing.push_back(Datagram {
                            destination: id,
                            bytes: Header::Departure { client, until }.bytes(),
                        });
                    }
                }
                peer.probe = now.saturating_add(PROBE);
            }
        }

        for id in lost {
            self.depart(id, self.streams[&id].until);
        }
    }
}

#[cfg(test)]
mod tests;
