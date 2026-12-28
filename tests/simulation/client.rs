use super::{
    Coverage,
    link::{Message, Network, Packet, Prefix},
    model::{Controls, Reference, World},
    scenario::{IDS, Scenario, choice},
};
use ggrsx::{Event, Session, SimulationBatch, Tick, TickInputs};
use std::{collections::VecDeque, time::Duration};

struct Snapshot {
    world: World,
    inputs: Option<TickInputs<Controls>>,
}

/// This is all the game can restore. The reference history is only available
/// to assertions, never to a worker that has lost a snapshot.
struct Game {
    oldest: u32,
    snapshots: VecDeque<Snapshot>,
    committed: u32,
    shots: Vec<(u64, u32)>,
}

impl Game {
    fn new() -> Self {
        Self {
            oldest: 0,
            snapshots: VecDeque::from([Snapshot {
                world: World::default(),
                inputs: None,
            }]),
            committed: 0,
            shots: Vec::new(),
        }
    }

    fn snapshot(&self, tick: u32) -> &Snapshot {
        &self.snapshots[(tick - self.oldest) as usize]
    }

    fn commit(&mut self, until: u32, settled: Tick, reference: &Reference) {
        // Validate the whole actual-input prefix immediately, even if the
        // game must wait for deliberate replays before releasing effects.
        assert!((self.committed..=settled.0).contains(&until));
        let first_shot = self.shots.len();
        for n in self.committed..settled.0 {
            let actual = &self.snapshots[(n + 1 - self.oldest) as usize];
            assert_eq!(
                actual.inputs.as_ref().unwrap(),
                &reference.inputs[n as usize],
                "actual input {n}"
            );
            assert_eq!(
                actual.world,
                reference.states[n as usize + 1],
                "snapshot {} with actual inputs",
                n + 1
            );
            if n >= until {
                continue;
            }
            for entry in &actual.inputs.as_ref().unwrap().clients {
                if let Some(shot) = entry.input.shot {
                    assert!(!self.shots.contains(&(entry.client.0, shot)));
                    self.shots.push((entry.client.0, shot));
                }
            }
        }
        self.committed = until;
        let end = reference.states[until as usize].shots as usize;
        assert_eq!(
            &self.shots[first_shot..],
            &reference.shots[first_shot..end],
            "committed shots through snapshot {until}"
        );
    }
}

struct Work {
    previously_settled: Tick,
    finish: u64,
    batch: SimulationBatch<Controls>,
}

pub struct Client {
    pub session: Session<Controls>,
    /// The local game has assigned inputs before this tick, including padding.
    pub assigned: u32,
    /// Each peer has told us it received our inputs before its entry here.
    pub acked: [u32; 3],
    id: usize,
    /// This can lead the game by one when we sampled before stalling.
    sampled: u32,
    game: Game,
    work: Option<Work>,
    /// This is when the game next asks for work, even after a stall.
    due: u64,
    /// The session sees local time while the scheduler uses global time.
    offset: u64,
    pub departed: bool,
    /// Actual inputs at the last advance, including those still checked by forced replay.
    pub settled: Tick,
    /// Completed history at the first worker barrier, before any transfer.
    pub frozen: Option<u32>,
    received: [Prefix; 3],
    /// Only an actual change to outstanding work counts as an invalidation.
    invalidated: bool,
    blocked: bool,
}

impl Client {
    pub fn new(id: usize, scenario: &Scenario) -> Self {
        let remotes = IDS[..scenario.players.len()]
            .iter()
            .copied()
            .filter(|&other| other != IDS[id]);
        let session = Session::new(
            IDS[id],
            IDS[0],
            remotes,
            scenario.players[id].options(scenario),
        )
        .unwrap();
        let offset = choice(scenario.seed, id as u64) % 10_000;
        Self {
            session,
            id,
            sampled: 0,
            assigned: 0,
            acked: [0; 3],
            game: Game::new(),
            work: None,
            due: offset % 7,
            offset,
            departed: false,
            settled: Tick::ZERO,
            frozen: None,
            received: Default::default(),
            invalidated: false,
            blocked: false,
        }
    }

    pub fn now(&self, time: u64) -> Duration {
        Duration::from_millis(time + self.offset)
    }

    pub fn busy(&self) -> bool {
        self.work.is_some()
    }

    pub fn wake(&self, goal: u32) -> u64 {
        let game = if let Some(work) = &self.work {
            work.finish
        } else if self.session.next_tick().0 < goal {
            self.due
        } else {
            u64::MAX
        };
        self.session.next_timeout().map_or(game, |at| {
            game.min((at.as_millis() as u64).saturating_sub(self.offset))
        })
    }

    // A packet or timer can change what we know, but only an advance can
    // issue simulation steps or tell the game it may commit their effects.
    fn boundaries(&self) -> (Tick, Tick) {
        (self.session.next_tick(), self.session.confirmed_until())
    }

    pub fn receive(&mut self, time: u64, packet: &Packet, reference: &Reference) {
        let before = self.boundaries();
        let source = packet.source;
        if let Message::Inputs { start, end, .. } = packet.message
            && !(source == 2 && (self.departed || self.session.recovering()))
        {
            let old = self.accepted(source);
            self.received[source].deliver(before.0.0, start, end);
            self.check_invalidation(source, old, reference);
        }
        self.session
            .receive_datagram(self.now(time), IDS[source], &packet.bytes);
        assert_eq!(self.boundaries(), before, "receipt moved the game clock");
    }

    pub fn accepted(&self, source: usize) -> u32 {
        self.received[source].end
    }

    pub fn repair(&mut self, source: usize, tick: u32, reference: &Reference) {
        assert_eq!(self.accepted(source), tick);
        self.received[source].end += 1;
        self.check_invalidation(source, tick, reference);
    }

    fn check_invalidation(&mut self, source: usize, old: u32, reference: &Reference) {
        if let Some(work) = &self.work {
            for step in &work.batch.steps {
                let tick = step.snapshot_tick.0 - 1;
                if (old..self.accepted(source)).contains(&tick) {
                    let actual = step
                        .inputs
                        .clients
                        .iter()
                        .find(|c| c.client == IDS[source])
                        .unwrap();
                    if actual.input != reference.scripts[source].inputs[tick as usize] {
                        self.invalidated = true;
                    }
                }
            }
        }
    }

    pub fn finish_if_due(&mut self, time: u64, reference: &Reference, coverage: &mut Coverage) {
        if self.work.as_ref().is_some_and(|w| w.finish <= time) {
            self.complete(reference, coverage);
        }
    }

    pub fn service_timer(&mut self, time: u64, coverage: &mut Coverage) {
        self.blocked = false;
        let now = self.now(time);
        if self.session.next_timeout().is_some_and(|at| at <= now) {
            coverage.busy_timer += u64::from(self.busy());
            let before = self.boundaries();
            for i in 0..self.received.len() {
                if i != 2 || !(self.session.recovering() || self.departed) {
                    self.received[i].resume();
                }
            }
            self.session.handle_timeout(now);
            assert_eq!(self.boundaries(), before, "timeout moved the game clock");
        }
    }

    pub fn service_game(
        &mut self,
        time: u64,
        goal: u32,
        scenario: &Scenario,
        reference: &Reference,
        coverage: &mut Coverage,
    ) {
        self.finish_if_due(time, reference, coverage);
        if !self.busy() && self.due <= time && self.session.next_tick().0 < goal {
            self.advance(time, scenario, reference, coverage);
        }
    }

    fn advance(
        &mut self,
        time: u64,
        scenario: &Scenario,
        reference: &Reference,
        coverage: &mut Coverage,
    ) {
        // Index the script by the input we want to simulate, not the number
        // of attempts. Retrying tick 7 must not consume tick 8's command.
        if self.session.recovering() {
            let previous = self.boundaries();
            assert_eq!(previous.1.0, self.game.committed);
            self.frozen.get_or_insert(self.settled.0);
            assert!(
                self.session
                    .advance_tick(|| panic!("sampled during recovery"))
                    .unwrap()
                    .is_none()
            );
            assert_eq!(self.boundaries(), previous);
            self.due = time + scenario.players[self.id].period_ms;
            return;
        }
        let tip = self.session.next_tick().0;
        let script = &reference.scripts[self.id];
        let sample = &script.samples[tip as usize];
        let old_delay = self.session.effective_input_delay();
        self.session.set_target_input_delay(sample.target).unwrap();
        assert_eq!(self.session.target_input_delay(), sample.target);

        let before = self.assigned;
        let fresh = self.sampled == tip;
        let previous = self.session.confirmed_until();
        let batch = self
            .session
            .advance_tick(|| {
                assert_eq!(self.sampled, tip, "retry consumed another sample");
                self.sampled += 1;
                self.assigned = sample.assigned_until;
                sample.controls.clone()
            })
            .unwrap();

        coverage.skips += u64::from(fresh && self.sampled > tip && self.assigned == before);
        coverage.padding += u64::from(self.assigned > before + 1 && before != 0);
        if self.assigned > before
            && sample.target < old_delay
            && (sample.controls.shot.is_some()
                || sample.controls.held != script.inputs[before as usize - 1].held)
        {
            coverage.protected += 1;
        }

        let player = scenario.players[self.id];
        self.due = time + player.period_ms;
        let end = self.session.next_tick().0;
        let confirmed = self.session.confirmed_until().0;
        assert!(previous.0 <= confirmed && confirmed <= end);
        let previously_settled = self.settled;
        self.settled = Tick(end.min(self.known(scenario.players.len())));
        assert!(self.settled >= previously_settled);
        assert!(end == tip || end == tip + 1);
        assert!(end <= self.sampled && self.sampled <= tip + 1);
        assert!(end - self.settled.0 <= player.prediction);
        assert_eq!(
            confirmed,
            self.settled.0.min(end.saturating_sub(player.replay.into()))
        );
        assert_eq!(
            self.session.required_snapshot_count(),
            1 + player.prediction.max(player.replay.into()) as usize
        );

        // An assignment through tick 12 when sampling tick 10 means two
        // ticks of delay. The reference counts the 13 inputs starting at zero.
        if self.sampled > tip {
            assert_eq!(
                self.session.effective_input_delay(),
                self.assigned - tip - 1
            );
        }

        let first = end.saturating_sub(self.session.rollback_window().max(1) as u32);
        assert!(
            self.session
                .local_inputs_since(Tick::ZERO)
                .eq((first..self.assigned).map(|n| (Tick(n), &script.inputs[n as usize])))
        );

        coverage.prediction = coverage.prediction.max(end - self.settled.0);
        coverage.stalls += u64::from(end == tip);
        self.blocked = self.sampled == tip;
        coverage.blocked += u64::from(self.blocked);

        let rebuild = self.check_corrections(previous.0, tip, batch.as_ref(), reference, coverage);
        if let Some(batch) = batch {
            self.check_batch(&batch, tip, rebuild, scenario, reference);
            coverage.corrections_only += u64::from(end == tip);
            let duration =
                choice(scenario.seed ^ 0x574f_524b ^ self.id as u64, time) % (player.worker_ms + 1);
            assert!(batch.start >= previous);
            self.work = Some(Work {
                previously_settled,
                finish: time + duration,
                batch,
            });
        } else {
            assert_eq!(end, tip);
            coverage.no_batch_confirm += u64::from(confirmed > previous.0);
            self.game.commit(confirmed, self.settled, reference);
        }
    }

    // A remote input can arrive while a worker is running a prediction.
    // The next batch must cover the earliest disagreement we now know about.
    fn check_corrections(
        &mut self,
        previous: u32,
        tip: u32,
        batch: Option<&SimulationBatch<Controls>>,
        reference: &Reference,
        coverage: &mut Coverage,
    ) -> u32 {
        let earliest = (previous..tip).find(|&n| {
            let old = self.game.snapshot(n + 1).inputs.as_ref().unwrap();
            let expected = &reference.inputs[n as usize];
            if self.departed && old.clients.len() != expected.clients.len() {
                return true;
            }
            old.clients.iter().any(|entry| {
                let remote = IDS.iter().position(|&id| id == entry.client).unwrap();
                self.accepted(remote) > n
                    && reference.scripts[remote].inputs[n as usize] != entry.input
            })
        });
        if let Some(wrong) = earliest {
            assert!(batch.is_some(), "missed correction at {wrong}");
        }
        if self.invalidated {
            assert!(earliest.is_some());
            coverage.invalidated += 1;
            self.invalidated = false;
        }
        earliest.unwrap_or(tip)
    }

    fn check_batch(
        &self,
        batch: &SimulationBatch<Controls>,
        tip: u32,
        rebuild: u32,
        scenario: &Scenario,
        reference: &Reference,
    ) {
        let replay = tip.saturating_sub(scenario.players[self.id].replay.into());
        assert_eq!(batch.start.0, replay.min(rebuild));
        assert_eq!(
            batch.steps.len(),
            (self.session.next_tick().0 - batch.start.0) as usize
        );
        assert!(!batch.steps.is_empty());

        for step in &batch.steps {
            let n = step.snapshot_tick.0 - 1;
            // Forced replay can start before the first correction. Those steps
            // must repeat the original predictions even if we know more now.
            if n < rebuild {
                assert_eq!(
                    Some(&step.inputs),
                    self.game.snapshot(n + 1).inputs.as_ref()
                );
                continue;
            }

            let expected = &reference.inputs[n as usize];
            if scenario.departure.is_some() && !self.departed {
                // Until this machine hears the departure report it still
                // predicts the third player's controls.
                assert!(step.inputs.membership_changes.is_empty());
                assert_eq!(step.inputs.clients.len(), 3);
            } else {
                assert_eq!(step.inputs.membership_changes, expected.membership_changes);
                assert_eq!(step.inputs.clients.len(), expected.clients.len());
            }

            for (entry, source) in step.inputs.clients.iter().zip([1, 0, 2]) {
                assert_eq!(entry.client, IDS[source]);
                let inputs = &reference.scripts[source].inputs;
                let until = self.accepted(source);
                if source == self.id || n < until {
                    assert_eq!(entry.input, inputs[n as usize], "available input {n}");
                } else {
                    // Predict the last held direction, never a shot or a counter.
                    // Compute this from the script, not the game's Input methods.
                    let held = until > 0 && inputs[until as usize - 1].held;
                    let prediction = Controls {
                        held,
                        ..Controls::default()
                    };
                    assert_eq!(
                        entry.input, prediction,
                        "player {source} prediction for {n} after {until} inputs"
                    );
                }
            }
        }
    }

    fn complete(&mut self, reference: &Reference, coverage: &mut Coverage) {
        let Work {
            batch,
            previously_settled,
            ..
        } = self.work.take().unwrap();
        let mut tick = batch.start.0;
        let mut world = self.game.snapshot(tick).world;
        let mut results = Vec::new();
        let mut changed = false;
        let mut changed_checksum = false;
        let mut replayed = false;
        let tip = self.game.oldest + self.game.snapshots.len() as u32 - 1;
        let distance = match self.session.options().sync_test {
            ggrsx::SyncTest::Disabled => 0,
            ggrsx::SyncTest::Replay { distance, .. } => u32::from(distance.get()),
        };
        for step in batch.steps {
            let inputs = step.inputs;
            world = world.play(&inputs);
            tick += 1;
            assert_eq!(step.snapshot_tick, Tick(tick));

            let options = self.session.options();
            let needed = options.sync_test.verifies()
                || options
                    .checksum_interval
                    .is_some_and(|n| tick.is_multiple_of(n.get()));
            assert_eq!(step.needs_checksum, needed);
            if needed {
                results.push((Tick(tick), world.checksum));
            }

            let index = (tick - self.game.oldest) as usize;
            if let Some(old) = self.game.snapshots.get_mut(index) {
                if tick <= previously_settled.0 {
                    assert_eq!(
                        old.inputs.as_ref(),
                        Some(&inputs),
                        "changed actual inputs at {}",
                        tick - 1
                    );
                    assert_eq!(old.world, world);
                    replayed = true;
                }
                let earlier = old.inputs.as_ref().unwrap();
                changed_checksum |= tick > tip.saturating_sub(distance)
                    && needed
                    && old.world.checksum != world.checksum;
                if earlier.membership_changes != inputs.membership_changes {
                    coverage.departure_corrections += 1;
                }
                if inputs.clients.iter().any(|entry| {
                    earlier
                        .clients
                        .iter()
                        .any(|e| e.client == entry.client && e.input != entry.input)
                }) {
                    changed = true;
                    coverage.rollback = coverage.rollback.max(tip + 1 - tick);
                }
                self.game.snapshots[index] = Snapshot {
                    world,
                    inputs: Some(inputs),
                };
            } else {
                assert_eq!(index, self.game.snapshots.len());
                if self.game.snapshots.len() == self.session.required_snapshot_count() {
                    self.game.snapshots.pop_front();
                    self.game.oldest += 1;
                }
                self.game.snapshots.push_back(Snapshot {
                    world,
                    inputs: Some(inputs),
                });
            }
        }
        assert_eq!(tick, self.session.next_tick().0);
        assert!(self.game.snapshots.len() <= self.session.required_snapshot_count());
        coverage.replay_correction += u64::from(replayed && changed);
        coverage.replaced +=
            u64::from(changed_checksum && self.session.options().sync_test.verifies());
        self.game
            .commit(self.session.confirmed_until().0, self.settled, reference);

        for (snapshot, value) in results.into_iter().rev() {
            self.session.submit_checksum(snapshot, value);
        }
    }

    pub fn audit(
        &mut self,
        network: &mut Network,
        count: usize,
        leaving: bool,
        coverage: &mut Coverage,
    ) {
        while let Some(event) = self.session.pop_event().unwrap() {
            match event {
                Event::Disconnected(id) if leaving && id == IDS[2] && !self.departed => {
                    assert!(coverage.cutoff.is_some(), "departure before both barriers");
                    assert!(!self.busy());
                    coverage.departures += 1;
                    self.departed = true
                }
                unexpected => panic!("unexpected event: {unexpected:?}"),
            }
        }

        for (peer, &id) in IDS[..count].iter().enumerate() {
            if self.id == peer || (self.departed && peer == 2) {
                assert!(self.session.network_stats(id).is_none());
                continue;
            }
            let stats = self
                .session
                .network_stats(id)
                .expect("lost an active client");
            let tip = self.session.next_tick().0;
            let playing = !self.session.recovering();
            assert_eq!(
                stats.waiting_for_input,
                playing && self.accepted(peer) + self.session.options().max_prediction <= tip
            );

            assert!(stats.unacked_inputs <= 128);
            let ack = self.assigned - stats.unacked_inputs;
            assert!(ack >= self.acked[peer] && ack <= network.acknowledged(self.id, peer));

            // Reserve a slot after every assigned input, even when the
            // requested delay would place a new sample on an occupied tick.
            let slot = self.assigned.max(tip + self.session.target_input_delay());
            assert_eq!(
                stats.waiting_for_ack,
                playing && self.sampled == tip && slot >= ack + 128
            );

            self.acked[peer] = ack;
            network.observe_progress(
                self.id,
                peer,
                ack,
                self.blocked && stats.unacked_inputs == 128,
                coverage,
            );

            // Recovery records travel through the authority, not the failed
            // client's datagram link. They cannot advance confirmation yet.
            if peer != 2 || !self.session.recovering() {
                assert!(self.session.inputs_known_until().0 <= network.received(peer, self.id));
            }
            assert!(self.settled.0 <= network.received(peer, self.id));
            coverage.backlog = coverage.backlog.max(stats.unacked_inputs);
        }
    }

    fn known(&self, active: usize) -> u32 {
        let mut known = self.assigned;
        for peer in 0..active {
            if self.id != peer && !(peer == 2 && self.departed) {
                known = known.min(self.accepted(peer));
            }
        }
        known
    }

    pub fn check_known_inputs(&self, active: usize) {
        assert_eq!(self.session.inputs_known_until().0, self.known(active));
    }
}
