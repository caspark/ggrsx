//! Rollback for a mesh of preconnected clients. The application owns sockets,
//! the monotonic clock and snapshots. See `examples/box_game.rs` for the drive loop.
#![forbid(unsafe_code)]
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::collections::BTreeMap;
const WINDOW: u32 = 128;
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

#[derive(Clone, Debug, PartialEq)]
pub struct ClientInput<I> {
    pub client: ClientId,
    pub input: I,
    pub predicted: bool,
}
/// Actual, consecutive inputs. Predictions only live in the issued simulation history.
#[derive(Default)]
struct Stream<I> {
    actual: BTreeMap<u32, I>,
    until: u32,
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
    streams: BTreeMap<ClientId, Stream<I>>,
    target: u32,
    delay: u32,
    sampled: bool,
    next: u32,
}
impl<I: Input> Session<I> {
    pub fn new(
        local: ClientId,
        remotes: impl IntoIterator<Item = ClientId>,
    ) -> Result<Self, Error> {
        let mut streams = BTreeMap::from([(local, Stream::default())]);
        for id in remotes {
            if streams.insert(id, Stream::default()).is_some() {
                return Err(Error::InvalidClient);
            }
        }
        Ok(Self {
            local,
            streams,
            target: 0,
            delay: 0,
            sampled: false,
            next: 0,
        })
    }
    pub fn next_tick(&self) -> Tick {
        Tick(self.next)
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
        if self.next == 0 && !self.sampled {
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
            local.actual.insert(tick, value);
        }
        local.until = until;
        Ok(())
    }

    pub fn received_until(&self, id: ClientId) -> Option<Tick> {
        self.streams.get(&id).map(|s| Tick(s.until))
    }
    pub fn accept(&mut self, id: ClientId, tick: Tick, input: I) -> Result<(), Error> {
        if id == self.local {
            return Err(Error::InvalidClient);
        }
        let s = self.streams.get_mut(&id).ok_or(Error::InvalidClient)?;
        if tick.0 != s.until || tick.0.saturating_sub(self.next) >= WINDOW {
            return Err(Error::InvalidInput);
        }
        s.until = s.until.checked_add(1).ok_or(Error::TickExhausted)?;
        s.actual.insert(tick.0, input);
        Ok(())
    }
    pub fn advance_tick(
        &mut self,
        collect: impl FnOnce() -> I,
    ) -> Result<Option<Vec<ClientInput<I>>>, Error> {
        if !self.sampled {
            self.sample(collect())?;
        }
        if self.streams.values().any(|s| s.until <= self.next) {
            return Ok(None);
        }
        let mut values = Vec::new();
        for (&client, s) in &mut self.streams {
            let (input, predicted) = s.at(self.next)?;
            values.push(ClientInput {
                client,
                input,
                predicted,
            });
            s.actual
                .retain(|&t, _| t >= self.next.saturating_sub(WINDOW));
        }
        self.next = self.next.checked_add(1).ok_or(Error::TickExhausted)?;
        self.sampled = false;
        Ok(Some(values))
    }
}
