//! `Rollback` compares actual inputs with the predictions the game used to simulate each tick.

use crate::{
    AdvanceError, ClientId, ClientInput, Desync, Input, InvalidInputDelay, MembershipChange,
    Network, NetworkUpdate, Options, SessionCreationError, SessionFailure, SimulationBatch,
    SimulationStep, Tick, TickExhausted, TickInputs,
    wire::{Encoder, Record},
};
use std::collections::BTreeMap;

/// Move this message to [`Network::apply`] in production order. It contains
/// either a whole group of encoded inputs or progress on completed work.
#[derive(Debug)]
#[must_use]
pub struct LocalUpdate(pub(crate) Submission);

#[derive(Debug)]
pub(crate) enum Submission {
    Assignments {
        start: Tick,
        records: Vec<Record>,
    },
    Progress {
        next: Tick,
        checksums: Vec<(Tick, u128)>,
    },
}

/// The two results are independent. A first stall may produce only assignments;
/// a successful retry can produce a batch without collecting any input.
#[derive(Debug)]
#[must_use]
pub struct Advance<I> {
    /// Send this before simulating, even when there is no batch.
    pub assignments: Option<LocalUpdate>,
    /// Execute every step and submit its requested checksum before advancing again.
    pub batch: Option<SimulationBatch<I>>,
}

#[derive(Default)]
struct Sender {
    encoder: Encoder,
    /// Highest completed tip already sent to networking.
    reported: Tick,
    /// We have gathered checksums through this settled snapshot, even if
    /// the game deliberately replays those same inputs again.
    gathered: Tick,
    checksums: Vec<(Tick, u128)>,
}

#[derive(Default)]
struct Stream<I> {
    actual: BTreeMap<Tick, I>,
    until: Tick,
    ended: bool,
    prediction: Option<I>,
}

impl<I: Input> Stream<I> {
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

/// Own this alongside your simulation. It schedules inputs and decides which
/// snapshots to restore. The game owns those snapshots and all simulation work.
pub struct Rollback<I> {
    local: ClientId,
    options: Options,
    streams: BTreeMap<ClientId, Stream<I>>,
    sender: Option<Sender>,
    failure: Option<SessionFailure>,
    target: u32,
    delay: u32,
    sampled: bool,
    next: Tick,
    /// Earlier inputs are actual, but deliberate replay can still need them.
    settled: Tick,
    history: BTreeMap<Tick, TickInputs<I>>,
    checksums: BTreeMap<Tick, u128>,
    /// Snapshot to expected result, if the replay must match a previous run.
    requested: BTreeMap<Tick, Option<u128>>,
}

impl<I: Input> Rollback<I> {
    /// Start with established routes. List each other client once, including
    /// the authority unless it is local. Keep the two return values paired.
    pub fn online(
        local: ClientId,
        authority: ClientId,
        remotes: impl IntoIterator<Item = ClientId>,
        options: Options,
    ) -> Result<(Self, Network<I>), SessionCreationError> {
        let mut rollback = Self::offline(local, options)?;
        for id in remotes {
            if rollback.streams.insert(id, Stream::default()).is_some() {
                return Err(SessionCreationError::DuplicateClient(id));
            }
        }
        if !rollback.streams.contains_key(&authority) {
            return Err(SessionCreationError::UnknownAuthority(authority));
        }

        rollback.sender = Some(Sender::default());
        let network = Network::new(local, authority, rollback.streams.keys().copied(), options);
        Ok((rollback, network))
    }

    /// Start a local game. Offline play skips encoding; pass an empty array
    /// of updates on every advance and skip the progress handoff.
    pub fn offline(local: ClientId, options: Options) -> Result<Self, SessionCreationError> {
        if options.max_prediction > 127 {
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

        Ok(Self {
            local,
            options,
            streams: BTreeMap::from([(local, Stream::default())]),
            sender: None,
            failure: None,
            target: 0,
            delay: 0,
            sampled: false,
            next: Tick::ZERO,
            settled: Tick::ZERO,
            history: BTreeMap::new(),
            checksums: BTreeMap::new(),
            requested: BTreeMap::new(),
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
            .filter(|s| !s.ended)
            .map(|s| s.until)
            .min()
            .unwrap_or(self.next)
    }

    /// After applying the latest batch, commit effects and discard snapshots
    /// before this tick. If the game has run ten known inputs and deliberately
    /// replays the last two, keep snapshot 8 and commit effects through input 7.
    pub fn confirmed_until(&self) -> Tick {
        self.settled
            .min(self.next.history_start(self.options.sync_test.distance()))
    }

    /// The settings chosen at construction. Use [`Self::effective_input_delay`]
    /// for the current delay.
    pub fn options(&self) -> Options {
        self.options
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
        if ticks > 127 {
            return Err(InvalidInputDelay(ticks));
        }

        self.target = ticks;
        if self.streams[&self.local].until == Tick(0) {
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

    /// Submit a requested snapshot result once. A disagreement on unchanged
    /// inputs returns both local results. Ignore late work after failure.
    ///
    /// # Panics
    ///
    /// Panics on duplicate or unsolicited submissions during play.
    pub fn submit_checksum(&mut self, tick: Tick, value: u128) -> Option<Desync> {
        if self.failure.is_some() {
            return None;
        }

        let expected = self.requested.remove(&tick).unwrap_or_else(|| {
            panic!("the session is not waiting for a checksum for snapshot {tick}")
        });
        self.checksums.insert(tick, value);
        expected
            .filter(|&original| original != value)
            .map(|original| Desync {
                tick,
                first: (self.local, original),
                second: (self.local, value),
            })
    }

    fn fail(&mut self, cause: SessionFailure) -> AdvanceError {
        AdvanceError::SessionFailed(*self.failure.get_or_insert(cause))
    }

    // Gather before another batch can replace a result, even when the game
    // hasn't collected progress yet. An empty retry can still owe a report.
    fn gather_checksums(&mut self) -> Result<(), AdvanceError> {
        if let Some((&tick, _)) = self.requested.first_key_value() {
            return Err(AdvanceError::MissingChecksum(tick));
        }

        if let Some(sender) = &mut self.sender
            && let Some(interval) = self.options.checksum_interval
            && sender.gathered < self.settled
        {
            use std::ops::Bound::{Excluded, Included};

            for (&tick, &value) in self
                .checksums
                .range((Excluded(sender.gathered), Included(self.settled)))
            {
                if tick.0.is_multiple_of(interval.get()) {
                    // One attempt can settle 127 predictions and a new tick.
                    if sender.checksums.len() == 128 {
                        return Err(self.fail(SessionFailure::InvalidHandoff));
                    }
                    sender.checksums.push((tick, value));
                }
            }
            sender.gathered = self.settled;
        }
        Ok(())
    }

    /// After **every** online attempt, even a stall, hand any returned message
    /// to [`Network::apply`]. Finish the batch first: this reports completed
    /// simulation time and newly settled checksums. A second read returns None.
    /// Skipping reads can overflow the 128-report outbox and end the game with
    /// [`SessionFailure::InvalidHandoff`].
    pub fn take_progress(&mut self) -> Result<Option<LocalUpdate>, AdvanceError> {
        if let Some(cause) = self.failure {
            return Err(AdvanceError::SessionFailed(cause));
        }
        self.gather_checksums()?;
        let Some(sender) = &mut self.sender else {
            return Ok(None);
        };
        if sender.reported == self.next && sender.checksums.is_empty() {
            return Ok(None);
        }

        sender.reported = self.next;
        Ok(Some(LocalUpdate(Submission::Progress {
            next: self.next,
            checksums: std::mem::take(&mut sender.checksums),
        })))
    }

    fn sample(&mut self, input: I) -> Result<Option<LocalUpdate>, SessionFailure> {
        let local = self.streams.get_mut(&self.local).unwrap();
        let previous = local.actual.last_key_value().map(|(_, v)| v);
        if self.target < self.delay && previous.is_some_and(|prev| input.can_skip(prev)) {
            self.delay -= 1;
            return Ok(None);
        }

        let delay = self.delay.max(self.target);
        let assigned = self
            .next
            .checked_add(delay)
            .map_err(|TickExhausted| SessionFailure::TickExhausted)?;
        let until = assigned
            .checked_add(1)
            .map_err(|TickExhausted| SessionFailure::TickExhausted)?;
        let pad = (assigned > local.until).then(|| previous.map(Input::pad).unwrap_or_default());
        let padding = local
            .until
            .ticks_until(assigned)
            .map(|tick| (tick, pad.as_ref().unwrap().clone()));
        let additions: Vec<_> = padding.chain(std::iter::once((assigned, input))).collect();

        // A padding record is just as authoritative as the sample. Validate
        // the whole run before accepting any part of it.
        let assignments = if let Some(sender) = &mut self.sender {
            Some(LocalUpdate(Submission::Assignments {
                start: local.until,
                records: sender.encoder.prepare(&additions, self.options.max_bytes)?,
            }))
        } else {
            None
        };

        local.actual.extend(additions);
        local.until = until;
        self.delay = delay;
        Ok(assignments)
    }

    fn inputs(&mut self, tick: Tick) -> Option<TickInputs<I>> {
        let mut clients = Vec::with_capacity(self.streams.len());
        let mut membership_changes = Vec::new();
        for (&client, stream) in &mut self.streams {
            if stream.ended && stream.until == tick {
                membership_changes.push(MembershipChange::Left(client));
            }
            if stream.ended && tick >= stream.until {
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

    fn earliest_correction(&self) -> Option<Tick> {
        // If we predicted ticks 8 and 9 and only tick 8 arrived, compare
        // tick 8. A new guess for tick 9 is not evidence that we got it wrong.
        self.history.range(self.settled..).find_map(|(&tick, old)| {
            old.clients
                .iter()
                .any(|v| {
                    let s = &self.streams[&v.client];
                    s.ended && tick >= s.until
                        || s.actual.get(&tick).is_some_and(|actual| actual != &v.input)
                })
                .then_some(tick)
        })
    }

    /// Whether the latest incorporated view needs another input or a final
    /// stream end from this peer to run the next tick. Compare `next_tick()`
    /// before and after an attempt to tell whether it actually stalled.
    pub fn waiting_for_input(&self, client: ClientId) -> bool {
        client != self.local
            && self.streams.get(&client).is_some_and(|stream| {
                !stream.ended && self.next - stream.until >= i64::from(self.options.max_prediction)
            })
    }

    fn incorporate(&mut self, update: NetworkUpdate<I>) -> Result<(), SessionFailure> {
        let client = match &update {
            NetworkUpdate::Inputs { client, .. } | NetworkUpdate::Left { client, .. } => *client,
        };
        let stream = self
            .streams
            .get_mut(&client)
            .ok_or(SessionFailure::InvalidHandoff)?;
        if client == self.local || stream.ended {
            return Err(SessionFailure::InvalidHandoff);
        }

        match update {
            NetworkUpdate::Inputs { start, values, .. }
                if start == stream.until && !values.is_empty() =>
            {
                let count =
                    u32::try_from(values.len()).map_err(|_| SessionFailure::InvalidHandoff)?;
                let end = start
                    .checked_add(count)
                    .map_err(|_| SessionFailure::InvalidHandoff)?;
                stream.actual.extend(start.ticks_until(end).zip(values));
                stream.until = end;
                stream.prediction = None;
            }
            NetworkUpdate::Left { end, .. } if end == stream.until => stream.ended = true,
            _ => return Err(SessionFailure::InvalidHandoff),
        }
        Ok(())
    }

    /// Pass all queued network updates in order. This makes a single rollback
    /// decision, possibly correcting earlier predictions without moving the tip.
    /// Collect controls inside the closure: a first stall can consume a sample,
    /// but retries never consume a second one. A delay reduction can discard a
    /// skippable sample. Send assignments before running any simulation steps.
    ///
    /// Finish every step and submit its requested checksum before trying again.
    /// If a checksum is missing, these updates have already been incorporated;
    /// submit the missing result and retry with only new updates.
    pub fn advance_tick(
        &mut self,
        updates: impl IntoIterator<Item = NetworkUpdate<I>>,
        collect: impl FnOnce() -> I,
    ) -> Result<Advance<I>, AdvanceError> {
        if let Some(cause) = self.failure {
            return Err(AdvanceError::SessionFailed(cause));
        }

        for update in updates {
            self.incorporate(update).map_err(|cause| self.fail(cause))?;
        }
        self.gather_checksums()?;

        let oldest = self.next.history_start(self.rollback_window() as u32);
        self.checksums.retain(|&tick, _| tick > oldest);

        let assignments = if self.sampled {
            None
        } else {
            self.sample(collect()).map_err(|cause| self.fail(cause))?
        };
        let batch = self.batch().map_err(|cause| self.fail(cause))?;
        Ok(Advance { assignments, batch })
    }

    fn batch(&mut self) -> Result<Option<SimulationBatch<I>>, SessionFailure> {
        let known = self.inputs_known_until();
        let correction = self.earliest_correction();
        let advance = self.next - known < i64::from(self.options.max_prediction);
        self.sampled = !advance;
        if !advance && correction.is_none() {
            self.settled = self.next.min(known);
            return Ok(None);
        }

        let end = self
            .next
            .checked_add(u32::from(advance))
            .map_err(|_| SessionFailure::TickExhausted)?;
        let unchanged = correction.unwrap_or(self.next);
        let start = unchanged.min(self.next.history_start(self.options.sync_test.distance()));

        let mut steps = Vec::with_capacity(start.ticks_until(end).len());

        for tick in start.ticks_until(end) {
            let inputs = if tick < unchanged {
                self.history.get(&tick).cloned()
            } else {
                self.inputs(tick)
            }
            .ok_or(SessionFailure::HistoryUnavailable(tick))?;

            self.history.insert(tick, inputs.clone());

            // We already checked that `end` fits, and `tick` is less than `end`.
            let snapshot_tick = Tick(tick.0 + 1);
            steps.push(SimulationStep {
                snapshot_tick,
                inputs,
                needs_checksum: self.request_checksum(snapshot_tick, unchanged),
            });
        }

        self.next = end;
        self.settled = known.min(end);

        let oldest = end.history_start(self.rollback_window().max(1) as u32);
        self.history.retain(|&t, _| t >= oldest);
        for stream in self.streams.values_mut() {
            stream
                .actual
                .retain(|&t, _| t >= oldest || t.0 + 1 == stream.until.0);
        }

        Ok(Some(SimulationBatch { start, steps }))
    }
}

#[cfg(test)]
mod tests;
