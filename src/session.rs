//! Input scheduling, simulation batches and the mesh drive loop.

use crate::{
    AdvanceError, ChecksumError, ClientId, ClientInput, Datagram, Event, Input, InvalidInputDelay,
    MembershipChange, NetworkStats, NotActivePeer, Options, SessionCreationError, SessionFailure, SimulationBatch, SimulationStep,
    Tick, TickExhausted, TickInputs,
    peer::{PROBE, Peer, RESEND},
    wire::{self, Header, WINDOW},
};
use std::{collections::{BTreeMap, VecDeque}, time::Duration};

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
            Self::Encoding(wire::EncodingError::InputSerializationFailed) => SessionFailure::InputSerializationFailed,
            Self::Encoding(wire::EncodingError::InputTooLarge) => SessionFailure::InputTooLarge,
        }
    }
}

/// Cache one prediction per gap. Receiving actual inputs invalidates the cache.
#[derive(Default)]
struct Stream<I> {
    actual: BTreeMap<Tick, I>,
    until: Tick,
    left: Option<Tick>,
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

// Only small control packets are queued here. Large input windows are built
// lazily for a single peer at a time when the application drains them.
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
    queue: VecDeque<Event>,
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

/// Advance only after executing the entire previous batch and submitting its
/// requested checksums. You can service datagrams and timers while it runs.
/// Drain outgoing datagrams and events after each drive cycle. If the consumer
/// falls behind, excess control packets are dropped after 4,096 queued replies.
/// An undrained event queue of 4,096 entries stops
/// the session rather than silently losing a departure or desync.
pub struct Session<I> {
    local: ClientId,
    options: Options,
    streams: BTreeMap<ClientId, Stream<I>>,
    peers: BTreeMap<ClientId, Peer>,
    output: wire::Output,
    outgoing: Replies,
    packets: VecDeque<(ClientId, Tick, Vec<u8>)>,
    events: Events,
    target: u32,
    delay: u32,
    sampled: bool,
    next: Tick,
    confirmed: Tick,
    history: BTreeMap<Tick, TickInputs<I>>,
    checksums: BTreeMap<Tick, u128>,
    requested: BTreeMap<Tick, Option<u128>>,
    published: Tick,
}

impl<I: Input> Session<I> {
    /// Register each preconnected machine once. Empty `remotes` selects offline play.
    /// Invalid settings or duplicate IDs reject creation before any input is collected.
    pub fn new(
        local: ClientId,
        remotes: impl IntoIterator<Item = ClientId>,
        options: Options,
    ) -> Result<Self, SessionCreationError> {
        if options.max_prediction >= WINDOW {
            return Err(SessionCreationError::PredictionWindowTooLarge(options.max_prediction));
        }
        if options.target_bytes < 64 || options.target_bytes > options.max_bytes || options.max_bytes > 65535 {
            return Err(SessionCreationError::InvalidPacketLimits { target_bytes: options.target_bytes, max_bytes: options.max_bytes });
        }
        if options.disconnect_timeout <= PROBE * 2 {
            return Err(SessionCreationError::DisconnectTimeoutTooShort(options.disconnect_timeout));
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

    /// Next input to simulate after the outstanding batch, if any.
    pub fn next_tick(&self) -> Tick {
        self.next
    }

    /// Exclusive prefix known from all required streams, even in flight. Delay
    /// can put this ahead of simulation. Receipt alone does not commit a correction.
    pub fn inputs_known_until(&self) -> Tick {
        self.streams
            .values()
            .filter(|s| s.left.is_none())
            .map(|s| s.until)
            .min()
            .unwrap_or(self.next)
    }

    /// Exclusive end of the authoritative prefix after executing the issued batch.
    pub fn confirmed_until(&self) -> Tick {
        self.confirmed
    }

    /// After executing the issued batch, snapshots and reconciliation state
    /// strictly before this tick can be pruned. A forced replay can revisit
    /// confirmed ticks, so confirmation alone is not a retention boundary.
    pub fn earliest_replay_tick(&self) -> Tick {
        self.confirmed.min(self.next.history_start(self.options.sync_test.distance()))
    }

    pub fn options(&self) -> Options {
        self.options
    }

    /// Whether the starting roster contained only this machine. Losing all
    /// peers later does not turn an online session into an offline session.
    pub fn started_offline(&self) -> bool {
        self.streams.len() == 1
    }

    /// Retain this many prior snapshots in addition to the current one.
    pub fn rollback_window(&self) -> usize {
        self.options
            .max_prediction
            .max(self.options.sync_test.distance()) as usize
    }

    /// Number of snapshots to retain, including the current simulation tip.
    pub fn required_snapshot_count(&self) -> usize {
        self.rollback_window() + 1
    }

    /// Borrow an accepted input from the last `max(rollback_window(), 1)` ticks
    /// or the delayed future. Earlier inputs may no longer be available.
    pub fn local_input(&self, tick: Tick) -> Option<&I> {
        self.streams[&self.local].actual.get(&tick)
    }

    /// Borrow retained local inputs in order, starting at `since` (inclusive).
    /// Includes delayed inputs already assigned past the simulation tip.
    pub fn local_inputs_since(&self, since: Tick) -> impl Iterator<Item = (Tick, &I)> {
        self.streams[&self.local].actual.range(since..).map(|(&tick, input)| (tick, input))
    }

    /// Current delay after padding and any safe reductions so far.
    pub fn effective_input_delay(&self) -> u32 {
        self.delay
    }

    /// Requested delay. The effective delay can still differ while stalled or
    /// waiting for a sample the application permits us to skip.
    pub fn target_input_delay(&self) -> u32 {
        self.target
    }

    /// Request 0 to 127 ticks of delay. Before the first sample this sets the
    /// effective delay immediately. Later calls replace the target for the next
    /// fresh sample, never a stalled retry. Increases pad the missing suffix.
    /// Each reduction discards one skippable fresh sample, never buffered input.
    /// It can wait indefinitely if every sample matters.
    /// An invalid delay leaves both the target and effective delay unchanged.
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

    /// Submit each requested result exactly once before advancing again.
    /// An unexpected key leaves outstanding requests intact. A mismatch stops
    /// this session and is reported again on the next advance.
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
        let assigned = self.next.checked_add(delay).map_err(|TickExhausted| SampleError::TickExhausted)?;
        let until = assigned.checked_add(1).map_err(|TickExhausted| SampleError::TickExhausted)?;
        let pad = (assigned > local.until).then(|| previous.map(Input::pad).unwrap_or_default());
        let padding = local.until.ticks_until(assigned).map(|tick| (tick, pad.as_ref().unwrap().clone()));
        let additions: Vec<_> = padding.chain(std::iter::once((assigned, input))).collect();

        // No accepted padding or queued retransmission may escape a failed sample.
        if !self.peers.is_empty() {
            self.output.append(&additions, self.options.max_bytes).map_err(SampleError::Encoding)?;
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
            clients.push(ClientInput { client, input: stream.at(tick)? });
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

            // A skipped sample is still a fresh submission. Coalesce a simultaneous
            // timeout rather than serializing another copy of the same window.
            for peer in self.peers.values_mut() {
                peer.pending_send = true;
            }
        }
        Ok(())
    }

    fn earliest_correction(&self) -> Option<Tick> {
        // Compare only actual arrivals against predictions. A partially received
        // run must not replace a prediction just because its basis changed.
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

    /// Collect exactly once for a new tick, even on the first stall. Neither
    /// retries nor replay consume another sample. Backpressure from a full
    /// unacknowledged window stalls before collection. A correction may produce
    /// a batch without advancing the tip. Finish one batch before requesting another.
    /// Only ticks past the old tip count as new simulation work.
    ///
    /// Submit a missing checksum and retry without resampling. Every other
    /// [`AdvanceError`] requires stopping play. A failed local sample can have
    /// consumed the closure, but none of its records have been published.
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

        let end = self.next.checked_add(u32::from(advance)).map_err(|TickExhausted| {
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
            }.ok_or_else(|| {
                AdvanceError::SessionFailed(self.events.fail(SessionFailure::HistoryUnavailable(tick)))
            })?;

            self.history.insert(tick, inputs.clone());

            // The exclusive end is representable, so every resulting snapshot is too.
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

    pub fn network_stats(&self, id: ClientId) -> Option<NetworkStats> {
        let p = self.peers.get(&id)?;
        Some(NetworkStats {
            unacked_inputs: self.output.until.0 - p.acked.0,
            ..p.stats
        })
    }

    /// Smoothed simulation lead over the slowest active peer, in ticks.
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

    /// Drain until `None` after servicing a group of arrivals, timers or a tick.
    /// A returned datagram counts as sent even if the transport loses it.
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

    /// Supply authenticated source IDs. Malformed, oversized, unknown and
    /// out-of-window packets are ignored. Duplicates undergo framing and RLE
    /// checks, but their old input references may already be gone. Drain replies
    /// after each bounded group of arrivals, including during simulation.
    /// A departure report cannot revoke confirmed history. A conflict stops
    /// the session. [`Session::pop_event`] immediately reports [`SessionFailure::HistoryUnavailable`].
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

    // Do not publish the result of an outstanding batch. A received checksum
    // may also precede the actual inputs that make its snapshot authoritative.
    fn publish_checksums(&mut self) {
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

    /// End an active remote's stream at its received prefix. Local, unknown
    /// and already disconnected IDs return [`NotActivePeer`] without changes.
    /// Participants repeat departure reports every 250 ms. Any peer may report
    /// a departure; applications must enforce their own route and kick policy.
    pub fn disconnect(&mut self, id: ClientId) -> Result<(), NotActivePeer> {
        if !self.peers.contains_key(&id) {
            return Err(NotActivePeer { client: id });
        }

        // An active peer's received prefix always covers confirmed history.
        self.depart(id, self.streams[&id].until);
        Ok(())
    }

    fn report_departure(&mut self, id: ClientId, reported: Tick) {
        let stream = &self.streams[&id];
        let until = stream.until.min(reported);
        if stream.left.is_some_and(|old| old <= until) {
            return;
        }

        // Unlike local disconnects, a remote report can shorten the prefix
        // after confirmation. Never ask the application to revoke those effects.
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

    /// Absolute monotonic deadline, or `None` when no peers remain.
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

    /// Service due timers using the same monotonic origin as `receive`.
    /// Deliver arrivals first at a tie; timeout removes an expired peer. Use
    /// elapsed time from a recent origin. Deadlines clamp at `Duration::MAX`,
    /// where further elapsed time can no longer be represented.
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
            if now.saturating_sub(last) >= self.options.disconnect_timeout / 2 && !peer.interrupted {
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

                // As in GGRS, status is symmetric. Repeat it so losing the
                // initial report does not permanently strand another survivor.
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
