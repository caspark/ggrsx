//! Each machine schedules its own simulation and exchanges inputs with all peers.

use crate::{
    AdvanceError, ClientId, ClientInput, Datagram, Departure, Event, Input, InvalidInputDelay,
    KickError, MembershipChange, NetworkStats, Options, SessionCreationError, SessionFailure,
    SimulationBatch, SimulationStep, Tick, TickExhausted, TickInputs,
    peer::{PROBE, Peer, RESEND},
    wire::{self, Header, WINDOW},
};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    sync::Arc,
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

struct Plan {
    reason: Departure,
    end: Tick,
    /// Each guest confirms possession of both the decision and the inputs.
    ready: BTreeSet<ClientId>,
}

#[derive(Default)]
struct Plans {
    /// One decision per newly assigned authority input, in request order.
    pending: VecDeque<(ClientId, Departure)>,
    active: BTreeMap<ClientId, Plan>,
    /// The latest departure for which the authority authorized closure.
    retired: Tick,
    requested: bool,
    ended: bool,
}

#[derive(Debug, Serialize, Deserialize)]
enum Message {
    Prepare {
        round: u64,
        lost: ClientId,
        // The decision datagram might not have arrived yet.
        scheduled: Option<Tick>,
    },
    Receipt {
        round: u64,
        source: ClientId,
        until: Tick,
    },
    Frozen {
        round: u64,
        confirmed: Tick,
    },
    Fetch {
        round: u64,
        source: ClientId,
        start: Tick,
        end: Tick,
    },
    // One original compressed record follows this header.
    Data {
        round: u64,
        source: ClientId,
        tick: Tick,
    },
    Commit {
        round: u64,
        cutoff: Tick,
        // A guest may still be waiting for release past its own last input.
        local_end: Option<Tick>,
    },
    Link {
        peer: ClientId,
        degraded: bool,
    },
    Checksum {
        tick: Tick,
        value: u128,
    },
    Leave,
    Ready(ClientId),
    Release(ClientId),
    End,
}

struct Outgoing {
    message: Message,
    record: Option<Arc<[u8]>>,
}

#[derive(Default)]
struct Report {
    receipts: BTreeMap<ClientId, Tick>,
    confirmed: Option<Tick>,
}

#[derive(Default)]
struct Freeze {
    /// Only the next advance can acknowledge that the worker finished.
    ready: bool,
    /// A second loss before commitment adds to this set and invalidates reports.
    lost: BTreeSet<ClientId>,
    /// Each surviving guest contributes one report per round.
    reports: BTreeMap<ClientId, Report>,
    /// The authority waits for these donors before making a decision.
    fetching: BTreeMap<ClientId, (ClientId, Tick)>,
    /// The authority may request one consecutive range per lost stream.
    requested: BTreeSet<ClientId>,
    /// Bound recovery data by the window even if a sender never commits.
    limits: BTreeMap<ClientId, Tick>,
    /// An early loss can shorten a departure but can never extend it.
    scheduled: BTreeMap<ClientId, Tick>,
}

impl Freeze {
    fn all_reports_ready(&self) -> bool {
        self.ready
            && self
                .reports
                .values()
                .all(|report| report.confirmed.is_some())
    }

    fn exceeds_schedule(&self, source: ClientId, end: Tick) -> bool {
        self.scheduled
            .get(&source)
            .is_some_and(|&limit| end > limit)
    }

    fn removal(&self, source: ClientId, cutoff: Tick) -> Tick {
        self.scheduled
            .get(&source)
            .copied()
            .unwrap_or(cutoff)
            .min(cutoff)
    }
}

#[derive(Default)]
struct Control {
    /// Every new loss starts a round. Earlier replies may still be in flight.
    round: u64,
    freeze: Freeze,
    /// Membership messages take precedence over measurements and link notices.
    queues: BTreeMap<ClientId, VecDeque<Outgoing>>,
    /// For a slow transport, keep only the latest observation of each route.
    links: BTreeMap<ClientId, bool>,
    /// Guests send confirmed results without blocking on a slow transport.
    checksums: BTreeMap<Tick, u128>,
    /// The authority compares reports as they arrive, including its own.
    results: BTreeMap<Tick, BTreeMap<ClientId, u128>>,
}

impl Control {
    fn frozen(&self, id: ClientId) -> bool {
        self.freeze.lost.contains(&id)
    }

    fn send(&mut self, id: ClientId, message: Message) {
        self.queues.entry(id).or_default().push_back(Outgoing {
            message,
            record: None,
        });
    }
}

/// A session decides which inputs the application should simulate next. It keeps
/// the inputs needed to correct a prediction, but the application saves and
/// restores the game itself. Each machine runs its own session.
///
/// For example, if `next_tick()` is 10 and `confirmed_until()` is 8, the
/// session has asked the game to simulate through tick 9. It may still need
/// to correct or deliberately replay ticks 8 and 9.
///
/// Finish one batch and submit its requested checksums before asking for another.
/// While the game runs that batch, keep handling incoming packets and timers.
/// After each group of updates, check for events and send the outgoing datagrams.
/// The session drops additional datagram replies if 4,096 are waiting. If the
/// event queue fills to the same limit, the next event stops the session rather
/// than letting the game miss a departure or a checksum disagreement.
pub struct Session<I> {
    /// This ID represents everyone playing on this machine.
    local: ClientId,
    /// Only the authority can decide who leaves and when.
    authority: ClientId,
    /// Reliable messages travel between each guest and the authority.
    control: Control,
    /// These requests and decisions outlive individual datagrams.
    planned: Plans,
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
    /// connections. Include the authority in `remotes` unless it is local.
    /// To play offline, pass the local ID as the authority and no remote IDs.
    pub fn new(
        local: ClientId,
        authority: ClientId,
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

        if !streams.contains_key(&authority) {
            return Err(SessionCreationError::UnknownAuthority(authority));
        }

        Ok(Self {
            local,
            authority,
            control: Control::default(),
            planned: Default::default(),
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
            .filter(|s| s.left.is_none_or(|end| s.until < end))
            .map(|s| s.until)
            .min()
            .unwrap_or(self.next)
    }

    /// After applying the latest batch, commit effects and discard snapshots
    /// before this tick. If the game has run ten known inputs and deliberately
    /// replays the last two, keep snapshot 8 and commit effects through input 7.
    pub fn confirmed_until(&self) -> Tick {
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

    /// Submit each requested checksum once before advancing again. Replaying
    /// unchanged inputs with a different result produces an [`Event::Desync`].
    /// Late worker results are ignored after the session has ended.
    ///
    /// # Panics
    ///
    /// Panics if a live session did not request this snapshot's checksum
    /// or the application already submitted it for this batch.
    pub fn submit_checksum(&mut self, tick: Tick, value: u128) {
        if self.events.failure.is_some() || self.planned.ended {
            return;
        }

        let expected = self.requested.remove(&tick).unwrap_or_else(|| {
            panic!("the session is not waiting for a checksum for snapshot {tick}")
        });
        if let Some(original) = expected
            && original != value
        {
            self.events.push_back(Event::Desync {
                tick,
                first: (self.local, original),
                second: (self.local, value),
            });
            if self.events.failure.is_some() {
                return;
            }
        }

        self.checksums.insert(tick, value);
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
                .append(&additions, &self.planned.pending, self.options.max_bytes)
                .map_err(SampleError::Encoding)?;
        }

        local.actual.extend(additions);
        self.delay = delay;
        local.until = until;
        let first = self.output.until;
        self.output.until = until;
        for tick in first.ticks_until(until) {
            let Some((client, reason)) = self.planned.pending.pop_front() else {
                break;
            };
            let end = tick
                .checked_add(2)
                .map_err(|_| SampleError::TickExhausted)?;
            self.schedule(client, reason, end);
        }
        self.check_releases();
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

        // Already assigned controls remain immutable, even if some lie past
        // our departure. Keep playing and acknowledging until released.
        if self.streams[&self.local]
            .left
            .is_some_and(|t| self.output.until >= t)
        {
            self.sampled = true;
        }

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
    /// After supplying the last input for your own departure, keep calling
    /// this method until release. You may receive work without being asked
    /// for another sample.
    ///
    /// During recovery the first call after a batch reports the completed
    /// prefix simulated with actual inputs. It returns no work and does not collect input.
    ///
    /// If a checksum is missing, submit it and retry. A [`SessionFailure`]
    /// ends play. Even if `collect` has already run, the session never sends
    /// part of a sample that it could not encode.
    pub fn advance_tick(
        &mut self,
        collect: impl FnOnce() -> I,
    ) -> Result<Option<SimulationBatch<I>>, AdvanceError> {
        self.events.check().map_err(AdvanceError::SessionFailed)?;
        if self.planned.ended {
            return Ok(None);
        }
        if let Some((&tick, _)) = self.requested.first_key_value() {
            return Err(AdvanceError::MissingChecksum(tick));
        }

        self.publish_checksums();
        self.events.check().map_err(AdvanceError::SessionFailed)?;
        if self.recovering() {
            self.finish_freeze();
            self.events.check().map_err(AdvanceError::SessionFailed)?;
            return Ok(None);
        }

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

    /// Look up a gameplay route's measurements. Local, unknown and retired
    /// routes have no entry. A reliable release notice can still be in flight.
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
    pub fn pop_datagram(&mut self) -> Option<Datagram> {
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
    /// after each group of arrivals, even while the game is busy.
    pub fn receive_datagram(&mut self, now: Duration, id: ClientId, data: &[u8]) {
        if self.events.failure.is_some()
            || self.control.frozen(id)
            || data.len() > self.options.max_bytes
        {
            return;
        }
        let Some(peer) = self.peers.get_mut(&id) else {
            return;
        };
        let Ok((header, rest)) = postcard::take_from_bytes::<Header>(data) else {
            return;
        };

        let mut reply = None;
        let mut decision = None;
        let mut retirement = None;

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
            Header::Decision {
                start,
                ack,
                client,
                reason,
            } if id == self.authority
                && client != id
                && self.streams.contains_key(&client)
                && ack <= peer.sent_until =>
            {
                let Ok(end) = start.checked_add(2) else {
                    return;
                };
                // Out-of-order decisions wait for retransmission. A later
                // datagram can never acknowledge across this gap.
                if start > peer.rx.until || start >= self.next.window_end(WINDOW) {
                    return;
                }
                let until = Tick(start.0 + 1);
                let Some(values) = peer.rx.accept::<I>(start, rest, until) else {
                    return;
                };
                let stream = self.streams.get_mut(&id).unwrap();
                if start == stream.until {
                    decision = Some((client, reason, end));
                }
                stream.accept(values, peer.rx.until);
                peer.acked = peer.acked.max(ack);
                reply = Some(Header::Ack(stream.until));
            }
            _ if !rest.is_empty() => return,
            Header::Retired(end) if id == self.authority => {
                // Release can be stuck behind other reliable traffic. Once the
                // guest is gone its ACK must not stall a healthy game.
                retirement = Some(end);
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
        if peer.degraded {
            peer.degraded = false;
            self.link_changed(id, false);
        }
        if let Some(end) = retirement {
            self.retire_through(end);
        }
        if let Some((client, reason, end)) = decision {
            self.schedule(client, reason, end);
        }
        self.check_releases();
    }

    // Wait until the game has returned every result from the previous batch.
    // Publish only our confirmed snapshots. The authority can still compare
    // two guests' reports before it has reached their tick itself.
    fn publish_checksums(&mut self) {
        // Keep any locally verified replay results until their last use.
        let oldest = self.next.history_start(self.rollback_window() as u32);
        self.checksums.retain(|&tick, _| tick >= oldest);

        let Some(interval) = self.options.checksum_interval else {
            return;
        };

        let reports: Vec<_> = self
            .checksums
            .range((
                std::ops::Bound::Excluded(self.published),
                std::ops::Bound::Included(self.confirmed),
            ))
            .filter(|(tick, _)| tick.0.is_multiple_of(interval.get()))
            .map(|(&tick, &value)| (tick, value))
            .collect();
        for (tick, value) in reports {
            self.observe_checksum(self.local, tick, value);
        }
        self.published = self.confirmed;
    }

    /// This is the next deadline on the clock you use for [`Session::receive_datagram`],
    /// not a delay to add to the current time. A deadline in the past means
    /// work is ready now. There is no deadline after failure or when there are
    /// no remote clients left.
    pub fn next_timeout(&self) -> Option<Duration> {
        if self.events.failure.is_some() {
            return None;
        }

        self.peers
            .iter()
            .filter(|(id, _)| !self.control.frozen(**id))
            .map(|(_, peer)| {
                if peer.rx.ready() {
                    return Duration::ZERO;
                }

                let deadline = peer
                    .last_seen
                    .map(|last| {
                        if peer.degraded {
                            return Duration::MAX;
                        }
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

    /// Use elapsed time from the same starting point as [`Session::receive_datagram`].
    /// If a packet arrives exactly at a deadline, deliver it first so that an
    /// active peer does not time out. Choose a recent starting point because
    /// deadlines cannot advance past `Duration::MAX`.
    pub fn handle_timeout(&mut self, now: Duration) {
        if self.events.failure.is_some() {
            return;
        }

        let mut degraded = Vec::new();

        for (&id, peer) in &mut self.peers {
            if self.control.frozen(id) {
                continue;
            }

            let last = *peer.last_seen.get_or_insert(now);
            if !peer.degraded && now.saturating_sub(last) >= self.options.disconnect_timeout {
                degraded.push(id);
                peer.degraded = true;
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

                if self.local == self.authority && self.planned.retired != Tick::ZERO {
                    self.outgoing.push_back(Datagram {
                        destination: id,
                        bytes: Header::Retired(self.planned.retired).bytes(),
                    });
                }
                peer.probe = now.saturating_add(PROBE);
            }
        }

        for id in degraded {
            self.link_changed(id, true);
        }
        self.check_releases();
    }

    /// Ask to leave. Keep advancing, sending and receiving until you get
    /// [`Event::Released`] for your ID. Calling this again has no effect.
    /// The authority ends the game instead. Send its remaining reliable
    /// messages before closing the transport.
    pub fn leave(&mut self) {
        if self.events.failure.is_some() || self.planned.ended || self.planned.requested {
            return;
        }
        self.planned.requested = true;
        if self.local == self.authority {
            for &guest in self.peers.keys() {
                if !self.control.frozen(guest) {
                    self.control.send(guest, Message::End);
                }
            }
            self.end_session(true);
        } else if self.streams[&self.local].left.is_none() {
            self.control.send(self.authority, Message::Leave);
        }
    }

    /// Schedule a connected guest's removal. Only the authority can do this.
    /// Keep the routes open: the guest still supplies its last few inputs.
    /// If a route closes early, report it with [`Self::connection_lost`].
    pub fn kick(&mut self, client: ClientId) -> Result<(), KickError> {
        self.events.check().map_err(KickError::SessionFailed)?;
        if self.local != self.authority {
            return Err(KickError::NotAuthority);
        }
        if !self.request_departure(client, Departure::Kicked) {
            return Err(KickError::NotActiveGuest(client));
        }
        Ok(())
    }

    fn request_departure(&mut self, client: ClientId, reason: Departure) -> bool {
        if self.planned.ended
            || !self.peers.contains_key(&client)
            || self.control.frozen(client)
            || self.planned.active.contains_key(&client)
            || self.planned.pending.iter().any(|&(id, _)| id == client)
        {
            return false;
        }
        self.planned.pending.push_back((client, reason));
        true
    }

    fn end_session(&mut self, notify: bool) {
        self.planned.ended = true;
        self.peers.clear();
        self.packets.clear();
        self.outgoing.0.clear();
        if notify {
            self.events.push_back(Event::SessionEnded);
        }
    }

    fn schedule(&mut self, client: ClientId, reason: Departure, end: Tick) {
        // A recovery can overtake the datagram containing this instruction.
        // Keep the earlier departure and never apply a second Left.
        if self.streams[&client].left.is_some() || self.control.frozen(client) {
            return;
        }
        self.streams.get_mut(&client).unwrap().left = Some(end);
        self.planned.active.insert(
            client,
            Plan {
                reason,
                end,
                ready: BTreeSet::new(),
            },
        );
    }

    // The reliable Release can be delayed after the target has closed. Stop
    // using its gameplay route, but retain the plan for the reliable notice.
    fn retire_through(&mut self, end: Tick) {
        if end <= self.planned.retired
            || !self.planned.active.iter().any(|(&id, plan)| {
                id != self.local && plan.end == end && plan.ready.contains(&self.local)
            })
        {
            return;
        }

        self.planned.retired = end;
        let retired: Vec<_> = self
            .planned
            .active
            .iter()
            .filter_map(|(&id, plan)| {
                (id != self.local && plan.end <= end && plan.ready.contains(&self.local))
                    .then_some(id)
            })
            .collect();
        for client in retired {
            self.close_gameplay(client);
        }
    }

    fn close_gameplay(&mut self, client: ClientId) {
        self.peers.remove(&client);
        self.control.links.remove(&client);
        self.packets.retain(|(dest, _, _)| *dest != client);
        self.outgoing.0.retain(|d| d.destination != client);
    }

    fn cancel_plan(&mut self, client: ClientId) {
        self.planned.pending.retain(|&(id, _)| id != client);
        self.planned.active.remove(&client);
    }

    fn ready(&mut self, guest: ClientId, client: ClientId) -> Option<()> {
        if client == self.authority {
            return None;
        }
        if !self.peers.contains_key(&client) || self.control.frozen(client) {
            // A report for the previous roster was already on its way.
            return self.streams.contains_key(&client).then_some(());
        }
        let plan = self.planned.active.get_mut(&client)?;
        if self.peers[&guest].sent_until < plan.end.checked_sub(1)? || !plan.ready.insert(guest) {
            return None;
        }
        self.check_releases();
        Some(())
    }

    fn check_releases(&mut self) {
        if self.recovering() || self.planned.ended || self.events.failure.is_some() {
            return;
        }
        for (&client, plan) in &mut self.planned.active {
            if self.streams[&client].until >= plan.end
                && plan.ready.insert(self.local)
                && self.local != self.authority
            {
                self.control.send(self.authority, Message::Ready(client));
            }
        }
        if self.local != self.authority {
            return;
        }

        // Release in decision order. A later departure still needs the earlier
        // guest's inputs. The earlier guest need not wait for the later one.
        while let Some((&client, plan)) = self.planned.active.iter().min_by_key(|(_, p)| p.end) {
            if !plan.ready.contains(&self.local)
                || !self.peers.keys().all(|id| plan.ready.contains(id))
            {
                break;
            }
            for &guest in self.peers.keys() {
                self.control.send(guest, Message::Release(client));
            }
            self.release(client).expect("checked local possession");
        }
    }

    fn release(&mut self, client: ClientId) -> Option<()> {
        let plan = self.planned.active.remove(&client)?;
        if !plan.ready.contains(&self.local) || self.control.frozen(client) {
            return None;
        }
        self.planned.retired = self.planned.retired.max(plan.end);
        self.events.push_back(Event::Released {
            client,
            reason: plan.reason,
        });
        if client == self.local {
            self.end_session(false);
        } else {
            self.close_gameplay(client);
        }
        Some(())
    }

    /// The session is waiting for the survivors to agree on a departure.
    /// Keep servicing both channels and calling `advance_tick` when the
    /// previous worker finishes, even if no gameplay inputs are arriving.
    pub fn recovering(&self) -> bool {
        !self.planned.ended && !self.control.freeze.lost.is_empty()
    }

    /// Report a closed reliable connection. The authority recovers from the
    /// loss of a guest. A guest cannot continue without the authority.
    /// Silence on a gameplay route alone does not mean this link closed.
    pub fn connection_lost(&mut self, id: ClientId) {
        if self.events.failure.is_some() || !self.peers.contains_key(&id) || self.control.frozen(id)
        {
            return;
        }
        if self.local == self.authority {
            self.prepare(id, self.streams[&id].left);
        } else if id == self.authority {
            self.events.fail(SessionFailure::AuthorityLost);
        }
    }

    /// Call when the transport can accept one complete reliable message.
    /// Once returned, the bytes must reach this peer exactly once, in order,
    /// or the application must report the connection lost. Keep draining the
    /// authority's queues after a release or shutdown notice. Each message
    /// fits in 65,535 bytes, not counting your transport's own framing.
    pub fn pop_reliable(&mut self, destination: ClientId) -> Option<Vec<u8>> {
        if self.events.failure.is_some() || (self.planned.ended && self.local != self.authority) {
            return None;
        }

        if let Some(item) = self
            .control
            .queues
            .get_mut(&destination)
            .and_then(VecDeque::pop_front)
        {
            let mut bytes = postcard::to_allocvec(&item.message).unwrap();
            if let Some(record) = item.record {
                bytes.extend_from_slice(&record);
            }
            return Some(bytes);
        }

        if destination == self.authority && self.local != self.authority {
            if let Some((peer, degraded)) = self.control.links.pop_first() {
                return Some(postcard::to_allocvec(&Message::Link { peer, degraded }).unwrap());
            }
            if let Some((tick, value)) = self.control.checksums.pop_first() {
                return Some(postcard::to_allocvec(&Message::Checksum { tick, value }).unwrap());
            }
        }
        None
    }

    fn observe_checksum(&mut self, client: ClientId, tick: Tick, value: u128) {
        if self.local != self.authority {
            self.control.checksums.insert(tick, value);
            if self.control.checksums.len() > WINDOW as usize {
                self.control.checksums.pop_first();
            }
            return;
        }

        let results = self.control.results.entry(tick).or_default();
        if results.contains_key(&client) {
            return;
        }
        for (&other, &previous) in results.iter() {
            if value != previous {
                self.events.push_back(Event::Desync {
                    tick,
                    first: (other, previous),
                    second: (client, value),
                });
            }
        }
        results.insert(client, value);
        if self.control.results.len() > WINDOW as usize {
            self.control.results.pop_first();
        }
    }

    /// Deliver one authenticated message. Discard packets from previous
    /// sessions before calling this method. Invalid recovery data stops play:
    /// unlike a datagram, a reliable message will not be retried.
    pub fn receive_reliable(&mut self, id: ClientId, bytes: &[u8]) {
        if self.events.failure.is_some()
            || !self.peers.contains_key(&id)
            || self.control.frozen(id)
            || (self.local != self.authority && id != self.authority)
        {
            return;
        }

        let valid = bytes.len() <= 65535
            && postcard::take_from_bytes::<Message>(bytes)
                .ok()
                .and_then(|(msg, rest)| self.process(id, msg, rest))
                .is_some();
        if !valid {
            self.events.fail(SessionFailure::InvalidControl(id));
        }
    }

    fn process(&mut self, id: ClientId, msg: Message, rest: &[u8]) -> Option<()> {
        if !rest.is_empty() && !matches!(msg, Message::Data { .. }) {
            return None;
        }

        let authority = id == self.authority;
        match msg {
            Message::Prepare {
                round,
                lost,
                scheduled,
            } if authority
                && self.control.round.checked_add(1) == Some(round)
                && lost != id
                && self.peers.contains_key(&lost)
                && !self.control.frozen(lost)
                && scheduled.is_none_or(|end| end >= Tick(2))
                && self.streams[&lost]
                    .left
                    .is_none_or(|known| Some(known) == scheduled) =>
            {
                self.prepare(lost, scheduled);
            }
            Message::Leave if !authority => {
                self.request_departure(id, Departure::Left);
            }
            Message::Ready(client) if !authority => self.ready(id, client)?,
            Message::Release(client) if authority && self.control.freeze.lost.is_empty() => {
                self.release(client)?
            }
            Message::End if authority => self.end_session(true),
            // Guests can confirm ahead of us, but only with inputs we sent them.
            Message::Checksum { tick, value }
                if !authority
                    && tick > Tick::ZERO
                    && tick <= self.peers[&id].sent_until
                    && self
                        .options
                        .checksum_interval
                        .is_some_and(|n| tick.0.is_multiple_of(n.get())) =>
            {
                self.observe_checksum(id, tick, value);
            }
            Message::Link { peer, degraded }
                if !authority && peer != id && self.streams.contains_key(&peer) =>
            {
                // A report can outlive the route it describes.
                if peer == self.local
                    || (self.peers.contains_key(&peer) && !self.control.frozen(peer))
                {
                    self.events.push_back(Event::LinkChanged {
                        reporter: id,
                        peer,
                        degraded,
                    });
                }
            }
            Message::Receipt { round, .. }
            | Message::Frozen { round, .. }
            | Message::Data { round, .. }
            | Message::Fetch { round, .. }
                if round < self.control.round =>
            {
                // A second loss invalidated this reply while it was in transit.
            }
            Message::Receipt {
                round,
                source,
                until,
            } if !authority && round == self.control.round && self.control.frozen(source) => {
                let report = self.control.freeze.reports.get_mut(&id)?;
                // Our own prefix is trustworthy. Two guests can each be within
                // W of it and still disagree with one another by more than W.
                if until.0.abs_diff(self.streams[&source].until.0) > WINDOW
                    || report.confirmed.is_some()
                    || report.receipts.insert(source, until).is_some()
                {
                    return None;
                }
            }
            Message::Frozen { round, confirmed } if !authority && round == self.control.round => {
                let report = self.control.freeze.reports.get(&id)?;
                if confirmed > self.output.until
                    || report.confirmed.is_some()
                    || report.receipts.len() != self.control.freeze.lost.len()
                    || report.receipts.iter().any(|(&source, &until)| {
                        until < self.control.freeze.removal(source, confirmed)
                    })
                {
                    return None;
                }

                self.control.freeze.reports.get_mut(&id)?.confirmed = Some(confirmed);
                self.gather_if_ready();
            }
            Message::Fetch {
                round,
                source,
                start,
                end,
            } if authority
                && round == self.control.round
                && self.control.freeze.ready
                && self.control.frozen(source) =>
            {
                if self.control.freeze.exceeds_schedule(source, end)
                    || !self.control.freeze.requested.insert(source)
                {
                    return None;
                }
                self.send_records(id, source, start, end)?;
            }
            Message::Data {
                round,
                source,
                tick,
            } if round == self.control.round
                && self.control.freeze.ready
                && self.control.frozen(source) =>
            {
                if !authority {
                    let &(donor, end) = self.control.freeze.fetching.get(&source)?;
                    if id != donor || tick >= end {
                        return None;
                    }
                }

                let rx = &mut self.peers.get_mut(&source)?.rx;
                let end = tick.checked_add(1).ok()?;
                if tick != rx.until
                    || end > *self.control.freeze.limits.get(&source)?
                    || self.control.freeze.exceeds_schedule(source, end)
                {
                    return None;
                }

                let values = rx.accept::<I>(tick, rest, end)?;
                self.streams.get_mut(&source)?.accept(values, end);
                if !authority && self.control.freeze.fetching[&source].1 == end {
                    self.control.freeze.fetching.remove(&source);
                    if self.control.freeze.fetching.is_empty() && self.commit().is_none() {
                        self.events.fail(SessionFailure::InconsistentRecovery);
                    }
                }
            }
            Message::Commit {
                round,
                cutoff,
                local_end,
            } if authority
                && round == self.control.round
                && self.control.freeze.ready
                && local_end.is_none_or(|end| end >= Tick(2) && end < cutoff)
                && self.streams[&self.local]
                    .left
                    .is_none_or(|known| (known < cutoff).then_some(known) == local_end) =>
            {
                self.apply_commit(cutoff, local_end)?
            }
            _ => return None,
        }
        Some(())
    }

    fn link_changed(&mut self, peer: ClientId, degraded: bool) {
        self.events.push_back(Event::LinkChanged {
            reporter: self.local,
            peer,
            degraded,
        });
        if self.local != self.authority {
            self.control.links.insert(peer, degraded);
        }
    }

    fn prepare(&mut self, lost: ClientId, end: Option<Tick>) {
        // There can be at most one new round per original remote ID.
        self.control.round += 1;

        let mut losses = std::mem::take(&mut self.control.freeze.lost);
        losses.insert(lost);
        let mut limits = std::mem::take(&mut self.control.freeze.limits);
        limits.insert(lost, self.streams[&lost].until.window_end(WINDOW));
        let mut scheduled = std::mem::take(&mut self.control.freeze.scheduled);
        if let Some(end) = end {
            scheduled.insert(lost, end);
        }
        self.cancel_plan(lost);
        self.control.freeze = Freeze {
            scheduled,
            limits,
            lost: losses,
            ..Default::default()
        };

        // This route is closed. Retain the client's decoder and its window,
        // but no queued datagram should still ask the transport to use it.
        let peer = self.peers.get_mut(&lost).unwrap();
        peer.rx.freeze();
        peer.pending_send = false;
        self.packets.retain(|(dest, _, _)| *dest != lost);
        self.outgoing.0.retain(|d| d.destination != lost);
        self.control.queues.remove(&lost);
        self.control.links.remove(&lost);

        if self.local == self.authority {
            for &guest in self.peers.keys() {
                if !self.control.frozen(guest) {
                    self.control.freeze.reports.insert(guest, Report::default());
                    self.control.send(
                        guest,
                        Message::Prepare {
                            round: self.control.round,
                            lost,
                            scheduled: end,
                        },
                    );
                }
            }
        } else {
            // Replies to an abandoned round that the transport hasn't yet
            // accepted cannot help. Don't keep W records per abandoned round.
            if let Some(q) = self.control.queues.get_mut(&self.authority) {
                q.retain(|m| {
                    !matches!(
                        m.message,
                        Message::Data { .. } | Message::Receipt { .. } | Message::Frozen { .. }
                    )
                });
            }
        }
    }

    fn finish_freeze(&mut self) {
        if self.control.freeze.ready {
            return;
        }
        self.control.freeze.ready = true;
        if self.local == self.authority {
            self.gather_if_ready();
        } else {
            for source in self.control.freeze.lost.clone() {
                self.control.send(
                    self.authority,
                    Message::Receipt {
                        round: self.control.round,
                        source,
                        until: self.streams[&source].until,
                    },
                );
            }
            self.control.send(
                self.authority,
                Message::Frozen {
                    round: self.control.round,
                    confirmed: self.confirmed,
                },
            );
        }
    }

    fn cutoff(&self) -> Tick {
        self.control
            .freeze
            .reports
            .values()
            .filter_map(|r| r.confirmed)
            .max()
            .unwrap_or_default()
            .max(self.confirmed)
    }

    fn gather_if_ready(&mut self) {
        // This check can run when the local worker finishes or when the last
        // guest reports. Neither one necessarily caused the disagreement.
        if self.try_gather().is_none() {
            self.events.fail(SessionFailure::InconsistentRecovery);
        }
    }

    // If anyone confirmed a tick, that survivor has its input. The sender
    // could not run more than W records ahead of the slowest recipient's ACK,
    // so a donor still has the first record that recipient needs.
    fn try_gather(&mut self) -> Option<()> {
        if !self.control.freeze.all_reports_ready() {
            return Some(());
        }

        let cutoff = self.cutoff();
        for source in self.control.freeze.lost.clone() {
            let end = self.control.freeze.removal(source, cutoff);
            let start = self.streams[&source].until;
            let mut donor = self.local;
            let mut lowest = start;
            let mut highest = start;
            for (&guest, report) in &self.control.freeze.reports {
                let until = report.receipts[&source];
                lowest = lowest.min(until);
                if until > highest {
                    donor = guest;
                    highest = until;
                }
            }

            if highest < end || highest - lowest > i64::from(WINDOW) {
                return None;
            }
            if start < end {
                self.control.freeze.fetching.insert(source, (donor, end));
                self.control.send(
                    donor,
                    Message::Fetch {
                        round: self.control.round,
                        source,
                        start,
                        end,
                    },
                );
            }
        }
        if self.control.freeze.fetching.is_empty() {
            self.commit()?;
        }
        Some(())
    }

    fn send_records(
        &mut self,
        id: ClientId,
        source: ClientId,
        start: Tick,
        end: Tick,
    ) -> Option<()> {
        if end <= start || end - start > i64::from(WINDOW) {
            return None;
        }
        let queue = self.control.queues.entry(id).or_default();
        for tick in start.ticks_until(end) {
            let record = self.peers[&source].rx.recent.get(&tick)?.clone();
            queue.push_back(Outgoing {
                message: Message::Data {
                    round: self.control.round,
                    source,
                    tick,
                },
                record: Some(record),
            });
        }
        Some(())
    }

    // Queue every survivor's suffix before the decision. Even if another
    // connection closes immediately, its replacement round follows this
    // commitment in each surviving FIFO. No donor is needed after this point.
    fn commit(&mut self) -> Option<()> {
        let cutoff = self.cutoff();
        let reports = std::mem::take(&mut self.control.freeze.reports);
        for (id, report) in reports {
            for (source, start) in report.receipts {
                let end = self.control.freeze.removal(source, cutoff);
                if start < end {
                    self.send_records(id, source, start, end)?;
                }
            }

            let local_end = self.streams[&id].left.filter(|&end| end < cutoff);
            self.control.send(
                id,
                Message::Commit {
                    round: self.control.round,
                    cutoff,
                    local_end,
                },
            );
        }
        self.apply_commit(cutoff, None)
    }

    fn apply_commit(&mut self, cutoff: Tick, local_end: Option<Tick>) -> Option<()> {
        if local_end.unwrap_or(cutoff) > self.output.until
            || cutoff < self.confirmed
            || self
                .control
                .freeze
                .lost
                .iter()
                .any(|id| self.streams[id].until < self.control.freeze.removal(*id, cutoff))
        {
            return None;
        }

        // No survivor confirmed past this snapshot. Reports beyond it came
        // from lost clients, possibly from an earlier round whose departure
        // took effect later. Those snapshots used a different roster.
        self.control.results.retain(|&tick, _| tick <= cutoff);

        let freeze = std::mem::take(&mut self.control.freeze);
        for &id in &freeze.lost {
            self.streams.get_mut(&id)?.left = Some(freeze.removal(id, cutoff));
            self.peers.remove(&id);
            self.events.push_back(Event::Disconnected(id));
        }
        self.check_releases();
        Some(())
    }
}

#[cfg(test)]
mod tests;
