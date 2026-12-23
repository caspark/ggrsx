//! Rollback for a preconnected mesh. A relay is fine: provide the authenticated
//! logical sender of each datagram and reject traffic from other sessions.
//! There is no handshake. Agree on IDs, input format, initial state, tick rate,
//! protocol version and packet limits before play. Match intervals to compare
//! checksums. Delay, replay distance and prediction limits are local policies.
//!
//! # Drive loop
//!
//! 1. Create a [`Session`] and save snapshot zero. Keep `rollback_need() + 1`
//!    snapshots, including the current one.
//! 2. Call `receive` for arrivals and `handle_timeout` at `next_timeout`, using
//!    one local monotonic origin. Drain `pop_event` and `pop_outgoing` until empty.
//!    Keep servicing the network while stalled or executing a batch.
//! 3. When due, call `advance_tick` with a closure that consumes fresh controls.
//!    Drain new output immediately. No batch means wait for input or a deadline.
//! 4. Restore the batch's starting snapshot, apply each tick in order, and save
//!    the result. Submit requested checksums by resulting snapshot before the
//!    next advance. Only work past the previous tip moves the simulation clock.
//! 5. Commit effects for inputs strictly before `confirmed_until` only after
//!    executing the corresponding batch. A retry can confirm unchanged inputs
//!    without a batch. Do not release the same effect twice on replay.
//!
//! The application owns routing, clock, world and presentation. See the
//! `box_game` example. Peer checksums are best-effort diagnostics. Disconnect
//! reports are distributed, not consensus: unequal delivery can end the session
//! if peers disagree about already confirmed history.
#![forbid(unsafe_code)]
mod peer;
mod wire;
pub use peer::NetworkStats;
use peer::{PROBE, Peer, RESEND};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::{
    collections::{BTreeMap, VecDeque},
    time::Duration,
};
use wire::{Header, WINDOW};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct ClientId(pub u64);

/// Snapshot N precedes input N. Boundaries are exclusive, including confirmation.
#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
pub struct Tick(pub u32);

impl Tick {
    // Clamp history and look-ahead windows only. Simulation advancement must fail
    // on exhaustion rather than returning the same tick twice.
    fn history_start(self, count: u32) -> Self {
        Self(self.0.saturating_sub(count))
    }

    fn window_end(self, count: u32) -> Self {
        Self(self.0.saturating_add(count))
    }

    pub fn checked_add(self, offset: u32) -> Result<Self, Error> {
        self.0
            .checked_add(offset)
            .map(Self)
            .ok_or(Error::TickExhausted)
    }
}

impl std::ops::Sub for Tick {
    type Output = i64;

    fn sub(self, rhs: Self) -> i64 {
        i64::from(self.0) - i64::from(rhs.0)
    }
}

/// One client's input per tick. Methods must be deterministic. Equality must
/// mean identical simulation behavior: equal predictions are not rolled back.
/// Serialization must round-trip without changing these semantics.
/// Bound all collections in your deserializer,
/// including nested fields. A packet byte limit cannot bound allocations made by serde.
pub trait Input: Clone + Default + PartialEq + Serialize + DeserializeOwned {
    /// Speculate once from the last actual input and repeat until a correction.
    fn predict(&self) -> Self;

    /// Increasing delay creates a gap in the authoritative input stream.
    /// With delay 2, sample 10 occupies tick 12. At delay 4, sample 11 goes to
    /// tick 15. Fill ticks 13 and 14 with copies of `sample_10.pad()`: keep
    /// held controls but clear one-shot commands. All peers play these inputs,
    /// even when prediction is disabled. Initial padding uses `Default`.
    fn pad(&self) -> Self;

    /// Can we discard this fresh sample to reduce delay by one? `previous` is
    /// the last buffered input. Even identical commands may need separate ticks.
    fn can_skip(&self, previous: &Self) -> bool;
}

/// Network records use Postcard, XOR against the preceding tick and per-tick
/// run-length encoding. Every fresh submission and periodic retry resends the
/// unacknowledged suffix (up to 128 records). Loss amplifies large inputs.
/// A packet expands to at most 8 MiB; bound application collections as well.
#[derive(Clone, Copy, Debug)]
pub struct Options {
    /// Maximum number of speculative ticks (0 to 127). Zero selects lockstep.
    pub max_prediction: u32,
    /// Replay this many previous ticks (up to 65,535) before each new tick. Zero disables forced replay.
    pub sync_test_distance: u32,
    /// Disable to exercise forced replay without the cost of checksumming each
    /// result. Network checksum requests are independent of this setting.
    pub verify_replay: bool,
    /// Compare confirmed snapshot checksums with peers at multiples of this interval.
    pub checksum_interval: Option<u32>,
    /// Split between records at this soft limit (at least 64 bytes). One larger
    /// record travels alone; the library never fragments a record.
    pub target_bytes: usize,
    /// Hard limit including protocol framing. Must be between `target_bytes`
    /// and 65,535. Each record must fit with its length, starting tick and a
    /// five-byte ACK. Subtract application headers and respect transport limits.
    pub max_bytes: usize,
    /// Must exceed 500 ms so idle peers can exchange at least two probes.
    pub disconnect_timeout: Duration,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            max_prediction: 8,
            sync_test_distance: 0,
            verify_replay: true,
            checksum_interval: None,
            target_bytes: 1200,
            max_bytes: 65507,
            disconnect_timeout: Duration::from_secs(5),
        }
    }
}

/// Invalid options, client IDs and unexpected checksum keys reject the operation.
/// For a missing checksum, submit the result and retry without resampling.
/// Stop the session on other errors: encoding, tick exhaustion, event overflow,
/// unavailable history and replay mismatches invalidate continued simulation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    InvalidOptions,
    InvalidClient,
    InputTooLarge,
    InvalidInput,
    TickExhausted,
    HistoryUnavailable,
    EventOverflow,
    MissingChecksum(Tick),
    UnexpectedChecksum(Tick),
    ReplayMismatch(Tick),
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "rollback session: {self:?}")
    }
}

impl std::error::Error for Error {}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MembershipChange {
    Left(ClientId),
}

#[derive(Clone, Debug, PartialEq)]
pub struct ClientInput<I> {
    pub client: ClientId,
    pub input: I,
    /// Diagnostic provenance of this execution. An unchanged replay prefix
    /// retains the original flag. Never branch simulation on the flag.
    pub predicted: bool,
}

#[derive(Clone, Debug, PartialEq)]
pub struct TickInputs<I> {
    /// Active clients in ascending ID order, after this tick's membership changes.
    pub clients: Vec<ClientInput<I>>,
    pub membership_changes: Vec<MembershipChange>,
}

#[derive(Debug)]
/// Restore snapshot `start` once. Execute every input in order and retain
/// the new snapshots, replacing any speculative versions. Apply membership
/// changes before the corresponding tick. Never replay from live peer state.
pub struct SimulationBatch<I> {
    pub start: Tick,
    pub inputs: Vec<TickInputs<I>>,
}

#[derive(Debug)]
pub struct Datagram {
    pub destination: ClientId,
    pub bytes: Vec<u8>,
}

/// Asynchronous notifications. Update UI and routing, not simulation state:
/// use `TickInputs::membership_changes` for changes that recur on replay.
#[derive(Debug)]
pub enum Event {
    Interrupted {
        client: ClientId,
        deadline: Duration,
    },
    Resumed(ClientId),
    Disconnected(ClientId),
    /// Best effort. Repeated reports can produce duplicate notifications.
    Desync {
        client: ClientId,
        tick: Tick,
        local: u128,
        remote: u128,
    },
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

    fn at(&mut self, tick: Tick) -> Result<(I, bool), Error> {
        if tick < self.until {
            return self
                .actual
                .get(&tick)
                .cloned()
                .map(|input| (input, false))
                .ok_or(Error::HistoryUnavailable);
        }
        let value = self.prediction.get_or_insert_with(|| {
            self.actual
                .last_key_value()
                .map(|(_, last)| last.predict())
                .unwrap_or_default()
        });
        Ok((value.clone(), true))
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
    overflow: bool,
}

impl Events {
    fn push_back(&mut self, event: Event) {
        if self.queue.len() == 4096 {
            self.overflow = true;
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
    error: Option<Error>,
}

impl<I: Input> Session<I> {
    /// Register each preconnected machine once. Empty `remotes` selects offline play.
    pub fn new(
        local: ClientId,
        remotes: impl IntoIterator<Item = ClientId>,
        options: Options,
    ) -> Result<Self, Error> {
        if options.max_prediction >= WINDOW
            || options.sync_test_distance > u16::MAX.into()
            || options.checksum_interval == Some(0)
            || options.target_bytes < 64
            || options.target_bytes > options.max_bytes
            || options.max_bytes > 65535
            || options.disconnect_timeout <= PROBE * 2
        {
            return Err(Error::InvalidOptions);
        }

        let mut streams = BTreeMap::from([(local, Stream::default())]);
        let mut peers = BTreeMap::new();
        for id in remotes {
            if streams.insert(id, Stream::default()).is_some() {
                return Err(Error::InvalidClient);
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
            error: None,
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

    pub fn options(&self) -> Options {
        self.options
    }

    /// Whether the starting roster contained only this machine. Losing all
    /// peers later does not turn an online session into an offline session.
    pub fn is_offline(&self) -> bool {
        self.streams.len() == 1
    }

    /// Retain this many prior snapshots in addition to the current one.
    pub fn rollback_need(&self) -> usize {
        self.options
            .max_prediction
            .max(self.options.sync_test_distance) as usize
    }

    /// Borrow an accepted input from the last `max(rollback_need(), 1)` ticks
    /// or the delayed future. Earlier inputs may no longer be available.
    pub fn local_input(&self, tick: Tick) -> Option<&I> {
        self.streams[&self.local].actual.get(&tick)
    }

    pub fn input_delay(&self) -> u32 {
        self.delay
    }

    pub fn target_input_delay(&self) -> u32 {
        self.target
    }

    /// Request 0 to 127 ticks of delay. Before the first sample this sets the
    /// effective delay immediately. Later calls replace the target for the next
    /// fresh sample, never a stalled retry. Increases pad the missing suffix.
    /// Each reduction discards one skippable fresh sample, never buffered input.
    /// It can wait indefinitely if every sample matters.
    pub fn set_input_delay(&mut self, ticks: u32) -> Result<(), Error> {
        if ticks >= WINDOW {
            return Err(Error::InvalidOptions);
        }

        self.target = ticks;
        if self.output.until == Tick(0) {
            self.delay = ticks;
        }
        Ok(())
    }

    fn request_checksum(&mut self, snapshot: Tick, unchanged: Tick) {
        let verify = self.options.sync_test_distance > 0 && self.options.verify_replay;
        if verify
            || self
                .options
                .checksum_interval
                .is_some_and(|n| snapshot.0.is_multiple_of(n))
        {
            let previous = if verify && snapshot <= unchanged {
                self.checksums.get(&snapshot).copied()
            } else {
                None
            };
            self.requested.insert(snapshot, previous);
        }
    }

    /// Query with the snapshot produced *after* a simulated tick.
    pub fn needs_checksum(&self, tick: Tick) -> bool {
        self.requested.contains_key(&tick)
    }

    /// Submit each requested result exactly once before advancing again.
    pub fn submit_checksum(&mut self, tick: Tick, value: u128) -> Result<(), Error> {
        let expected = self
            .requested
            .remove(&tick)
            .ok_or(Error::UnexpectedChecksum(tick))?;
        if expected.is_some_and(|old| old != value) {
            self.error = Some(Error::ReplayMismatch(tick));
            return Err(Error::ReplayMismatch(tick));
        }

        self.checksums.insert(tick, value);
        Ok(())
    }

    fn sample(&mut self, input: I) -> Result<(), Error> {
        self.sampled = true;
        let local = self.streams.get_mut(&self.local).unwrap();
        let previous = local.actual.last_key_value().map(|(_, v)| v);
        if self.target < self.delay && previous.is_some_and(|prev| input.can_skip(prev)) {
            self.delay -= 1;
            return Ok(());
        }
        let delay = self.delay.max(self.target);

        let assigned = self.next.checked_add(delay)?;
        let until = assigned.checked_add(1)?;
        let pad = (assigned > local.until).then(|| previous.map(Input::pad).unwrap_or_default());
        let padding = (local.until.0..assigned.0).map(|n| (Tick(n), pad.as_ref().unwrap().clone()));
        let additions: Vec<_> = padding.chain(std::iter::once((assigned, input))).collect();

        // No accepted padding or queued retransmission may escape a failed sample.
        if !self.peers.is_empty() {
            self.output.append(&additions, self.options.max_bytes)?;
        }
        local.actual.extend(additions);
        self.delay = delay;
        local.until = until;
        self.output.until = until;
        Ok(())
    }

    fn inputs(&mut self, tick: Tick) -> Result<TickInputs<I>, Error> {
        let mut clients = Vec::with_capacity(self.streams.len());
        let mut membership_changes = Vec::new();
        for (&client, stream) in &mut self.streams {
            if stream.left == Some(tick) {
                membership_changes.push(MembershipChange::Left(client));
            }
            if stream.left.is_some_and(|end| tick >= end) {
                continue;
            }
            let (input, predicted) = stream.at(tick)?;
            clients.push(ClientInput {
                client,
                input,
                predicted,
            });
        }
        Ok(TickInputs {
            clients,
            membership_changes,
        })
    }

    fn collect_once(&mut self, collect: impl FnOnce() -> I) -> Result<(), Error> {
        let ack = self
            .peers
            .values()
            .map(|p| p.acked)
            .min()
            .unwrap_or(self.output.until);

        self.output.records.retain(|&t, _| t >= ack);

        if !self.sampled && self.next.0.saturating_sub(ack.0) + self.target.max(self.delay) < WINDOW
        {
            if let Err(err) = self.sample(collect()) {
                self.error = Some(err.clone());
                return Err(err);
            }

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
    pub fn advance_tick(
        &mut self,
        collect: impl FnOnce() -> I,
    ) -> Result<Option<SimulationBatch<I>>, Error> {
        if self.events.overflow {
            return Err(Error::EventOverflow);
        }
        if let Some(err) = &self.error {
            return Err(err.clone());
        }
        if let Some((&tick, _)) = self.requested.first_key_value() {
            return Err(Error::MissingChecksum(tick));
        }

        self.publish_checksums();
        self.collect_once(collect)?;

        let known = self.inputs_known_until();
        let correction = self.earliest_correction();

        let advance = self.sampled && self.next < known.window_end(self.options.max_prediction);
        if !advance && correction.is_none() {
            self.confirmed = self.next.min(known);

            self.publish_checksums();
            return Ok(None);
        }

        let end = self.next.checked_add(u32::from(advance))?;
        let unchanged = correction.unwrap_or(self.next);
        let start = unchanged.min(self.next.history_start(self.options.sync_test_distance));

        let mut inputs = Vec::new();

        for tick in (start.0..end.0).map(Tick) {
            let values = if tick < unchanged {
                self.history
                    .get(&tick)
                    .ok_or(Error::HistoryUnavailable)?
                    .clone()
            } else {
                self.inputs(tick)?
            };

            self.history.insert(tick, values.clone());
            inputs.push(values);
            self.request_checksum(tick.checked_add(1)?, unchanged);
        }

        if advance {
            self.sampled = false;
        }

        self.next = end;
        self.confirmed = known.min(end);

        let oldest = end.history_start(self.rollback_need().max(1) as u32);
        self.history.retain(|&t, _| t >= oldest);
        for stream in self.streams.values_mut() {
            stream
                .actual
                .retain(|&t, _| t >= oldest || t.0 + 1 == stream.until.0);
        }

        Ok(Some(SimulationBatch { start, inputs }))
    }
}

impl<I: Input> Session<I> {
    pub fn network_stats(&self, id: ClientId) -> Option<NetworkStats> {
        let p = self.peers.get(&id)?;
        Some(NetworkStats {
            send_queue_len: self.output.until.0 - p.acked.0,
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

    /// Drain after each drive cycle, even if advancement stalled.
    pub fn pop_event(&mut self) -> Option<Event> {
        self.events.queue.pop_front()
    }

    /// Drain until `None` after servicing a group of arrivals, timers or a tick.
    /// A returned datagram counts as sent even if the transport loses it.
    pub fn pop_outgoing(&mut self) -> Option<Datagram> {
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
    pub fn receive(&mut self, now: Duration, id: ClientId, data: &[u8]) {
        if data.len() > self.options.max_bytes {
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
                        .is_some_and(|n| tick.0.is_multiple_of(n)) =>
            {
                peer.checksums.entry(tick).or_insert(value);
            }
            Header::Departure { client, until }
                if client != self.local && client != id && self.streams.contains_key(&client) =>
            {
                if let Err(err) = self.depart(client, until) {
                    self.error = Some(err);
                }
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
            .history_start((self.rollback_need() as u32).max(2 * WINDOW));
        self.checksums.retain(|&tick, _| tick >= oldest);

        let Some(interval) = self.options.checksum_interval else {
            return;
        };

        for (&client, peer) in &mut self.peers {
            for (&tick, &value) in self.checksums.range((
                std::ops::Bound::Excluded(self.published),
                std::ops::Bound::Included(self.confirmed),
            )) {
                if tick.0.is_multiple_of(interval) {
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

    /// Participants repeat departure reports every 250 ms. Reports alone do
    /// not refresh liveness. Any participant may report a peer departure. This is not an authenticated
    /// kick mechanism; applications must enforce their own route and kick policy.
    /// End a stream at the end of its received prefix. Reports of a shorter
    /// prefix cannot revoke already confirmed inputs: fail instead of attempting
    /// a rollback beyond the application's retained timeline.
    pub fn disconnect(&mut self, id: ClientId) -> Result<(), Error> {
        if !self.peers.contains_key(&id) {
            return Err(Error::InvalidClient);
        }
        self.depart(id, self.streams[&id].until)
    }

    fn depart(&mut self, id: ClientId, reported: Tick) -> Result<(), Error> {
        let stream = self.streams.get_mut(&id).unwrap();
        let until = stream.until.min(reported);
        if stream.left.is_some_and(|old| old <= until) {
            return Ok(());
        }
        if until < self.confirmed {
            return Err(Error::HistoryUnavailable);
        }

        stream.left = Some(until);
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
        Ok(())
    }

    /// Absolute monotonic deadline, or `None` when no peers remain.
    pub fn next_timeout(&self) -> Option<Duration> {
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
            if let Err(err) = self.disconnect(id) {
                self.error = Some(err);
            }
        }
    }
}

#[cfg(test)]
mod tests;
