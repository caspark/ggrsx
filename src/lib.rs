//! Rollback for a mesh of preconnected clients. The application owns sockets,
//! the monotonic clock and snapshots. See `examples/box_game.rs` for the drive loop.
#![forbid(unsafe_code)]
mod peer;
mod wire;
pub use peer::NetworkStats;
use peer::Peer;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::{
    collections::{BTreeMap, VecDeque},
    time::Duration,
};
use wire::{Header, WINDOW};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct ClientId(pub u64);

/// Snapshot N precedes input N. Boundaries are exclusive, including confirmation.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Tick(pub u32);

/// One client's input per tick. Bound all collections in your deserializer,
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

#[derive(Clone, Copy, Debug)]
pub struct Options {
    pub target_bytes: usize,
    pub max_bytes: usize,
    pub disconnect_timeout: Duration,
}
impl Default for Options {
    fn default() -> Self {
        Self {
            target_bytes: 1200,
            max_bytes: 65507,
            disconnect_timeout: Duration::from_secs(5),
        }
    }
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    InvalidOptions,
    InvalidClient,
    InputTooLarge,
    InvalidInput,
    TickExhausted,
    HistoryUnavailable,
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
    pub predicted: bool,
}
#[derive(Clone, Debug, PartialEq)]
pub struct TickInputs<I> {
    pub clients: Vec<ClientInput<I>>,
    pub membership_changes: Vec<MembershipChange>,
}
#[derive(Debug)]
pub struct Datagram {
    pub destination: ClientId,
    pub bytes: Vec<u8>,
}
#[derive(Debug)]
pub enum Event {
    Interrupted {
        client: ClientId,
        deadline: Duration,
    },
    Resumed(ClientId),
    Disconnected(ClientId),
}

/// Actual, consecutive inputs. Predictions only live in the issued simulation history.
#[derive(Default)]
struct Stream<I> {
    actual: BTreeMap<u32, I>,
    until: u32,
    left: Option<u32>,
}
impl<I: Input> Stream<I> {
    fn at(&self, tick: u32) -> Result<(I, bool), Error> {
        if tick < self.until {
            return self
                .actual
                .get(&tick)
                .cloned()
                .map(|input| (input, false))
                .ok_or(Error::HistoryUnavailable);
        }
        Ok((
            self.actual
                .last_key_value()
                .map(|(_, last)| last.predict())
                .unwrap_or_default(),
            true,
        ))
    }
}

pub struct Session<I> {
    local: ClientId,
    options: Options,
    streams: BTreeMap<ClientId, Stream<I>>,
    peers: BTreeMap<ClientId, Peer>,
    output: wire::Output,
    outgoing: VecDeque<Datagram>,
    events: VecDeque<Event>,
    target: u32,
    delay: u32,
    sampled: bool,
    next: u32,
    confirmed: u32,
    error: Option<Error>,
}
impl<I: Input> Session<I> {
    pub fn new(
        local: ClientId,
        remotes: impl IntoIterator<Item = ClientId>,
        options: Options,
    ) -> Result<Self, Error> {
        if options.target_bytes < 64
            || options.target_bytes > options.max_bytes
            || options.max_bytes > 65535
            || options.disconnect_timeout.is_zero()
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
            events: Default::default(),
            target: 0,
            delay: 0,
            sampled: false,
            next: 0,
            confirmed: 0,
            error: None,
        })
    }
    pub fn next_tick(&self) -> Tick {
        Tick(self.next)
    }
    pub fn confirmed_until(&self) -> Tick {
        Tick(self.confirmed)
    }
    pub fn options(&self) -> Options {
        self.options
    }
    pub fn is_offline(&self) -> bool {
        self.streams.len() == 1
    }
    pub fn local_input(&self, tick: Tick) -> Option<&I> {
        self.streams[&self.local].actual.get(&tick.0)
    }
    pub fn input_delay(&self) -> u32 {
        self.delay
    }
    pub fn target_input_delay(&self) -> u32 {
        self.target
    }
    /// Reductions after startup wait indefinitely for skippable samples.
    pub fn set_input_delay(&mut self, ticks: u32) -> Result<(), Error> {
        if ticks >= WINDOW {
            return Err(Error::InvalidOptions);
        }
        self.target = ticks;
        if self.output.until == 0 {
            self.delay = ticks;
        }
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
        self.delay = self.delay.max(self.target);
        let assigned = self
            .next
            .checked_add(self.delay)
            .ok_or(Error::TickExhausted)?;
        let until = assigned.checked_add(1).ok_or(Error::TickExhausted)?;
        let pad = (assigned > local.until).then(|| previous.map(Input::pad).unwrap_or_default());
        let mut fresh = Some(input);
        for tick in local.until..until {
            let value = if tick == assigned {
                fresh.take().unwrap()
            } else {
                pad.as_ref().unwrap().clone()
            };
            if !self.peers.is_empty() {
                let bytes = postcard::to_allocvec(&value).map_err(|_| Error::InvalidInput)?;
                let record = wire::Record::new(&self.output.base, &bytes, self.options.max_bytes)?;
                self.output.base = bytes;
                self.output.records.insert(tick, record);
            }
            local.actual.insert(tick, value);
        }
        local.until = until;
        self.output.until = until;
        for (&id, peer) in &self.peers {
            peer.send(
                &self.output,
                id,
                self.options.target_bytes,
                &mut self.outgoing,
            );
        }
        Ok(())
    }
    fn inputs(&self, tick: u32) -> Result<TickInputs<I>, Error> {
        let mut clients = Vec::with_capacity(self.streams.len());
        let mut membership_changes = Vec::new();
        for (&client, stream) in &self.streams {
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
    /// A stalled attempt can still consume a sample or issue a correction.
    /// Only ticks past the old tip count as new simulation work.
    pub fn advance_tick(
        &mut self,
        collect: impl FnOnce() -> I,
    ) -> Result<Option<TickInputs<I>>, Error> {
        if let Some(err) = &self.error {
            return Err(err.clone());
        }
        let ack = self
            .peers
            .values()
            .map(|p| p.acked)
            .min()
            .unwrap_or(self.output.until);
        self.output.records.retain(|&t, _| t >= ack);
        if !self.sampled
            && self.next.saturating_sub(ack) + self.target.max(self.delay) < WINDOW
            && let Err(err) = self.sample(collect())
        {
            self.error = Some(err.clone());
            return Err(err);
        }
        let known = self
            .streams
            .values()
            .filter(|s| s.left.is_none())
            .map(|s| s.until)
            .min()
            .unwrap_or(self.next);

        if !self.sampled || self.next >= known {
            return Ok(None);
        }
        let values = self.inputs(self.next)?;
        self.next = self.next.checked_add(1).ok_or(Error::TickExhausted)?;
        self.confirmed = self.next;
        self.sampled = false;
        for stream in self.streams.values_mut() {
            stream
                .actual
                .retain(|&t, _| t >= self.next.saturating_sub(WINDOW));
        }
        Ok(Some(values))
    }
}
