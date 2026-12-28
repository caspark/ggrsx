//! `Rollback` counts issued ticks. The game stores only completed snapshots.
//! For timing probes, `Network` uses the last completed tick the game reported.

use super::{
    Coverage,
    model::{Controls, Reference, Shot, View, known, play},
    scenario::{IDS, Scenario, choice, index},
};
use ggrsx::{Advance, LocalUpdate, NetworkUpdate, Rollback, SimulationBatch, Tick, TickInputs};
use std::collections::{BTreeSet, VecDeque};

struct Snapshot {
    world: u128,
    inputs: Option<TickInputs<Controls>>,
}

impl Snapshot {
    fn validate(&self, expected: &TickInputs<Controls>, world: u128) -> Result<(), &'static str> {
        let actual = self.inputs.as_ref().ok_or("missing step")?;
        if actual.membership_changes != expected.membership_changes {
            return Err("membership");
        }
        if actual.clients != expected.clients {
            return Err("controls");
        }
        if self.world != world {
            return Err("world");
        }
        Ok(())
    }
}

pub struct Work {
    pub finish: u64,
    batch: SimulationBatch<Controls>,
    correction: u32,
    invalidated: bool,
}

pub enum Expected {
    Assignment(u32),
    Progress { tip: u32, reports: Vec<(u32, u128)> },
}

pub struct Mail {
    pub due: u64,
    pub update: LocalUpdate,
    pub expected: Expected,
}

pub struct Game {
    pub rollback: Rollback<Controls>,
    id: usize,
    pub sampled: u32,
    view: View,
    pub work: Option<Work>,
    pub due: u64,
    pub outbox: VecDeque<Mail>,
    pub committed: u32,
    pub settled: u32,
    pub completed: u32,
    snapshots: VecDeque<Snapshot>,
    pub shots: BTreeSet<Shot>,
    // Only assertions read this independent, nonpredicting game.
    actual: Vec<u128>,
}

impl Game {
    pub fn new(id: usize, rollback: Rollback<Controls>, settings: &Scenario) -> Self {
        Self {
            rollback,
            id,
            sampled: 0,
            view: View::default(),
            work: None,
            due: choice(settings.seed, id as u64) % 7,
            outbox: VecDeque::new(),
            committed: 0,
            settled: 0,
            completed: 0,
            snapshots: VecDeque::from([Snapshot {
                world: 0,
                inputs: None,
            }]),
            shots: BTreeSet::new(),
            actual: vec![0],
        }
    }

    pub fn assigned(&self) -> u32 {
        self.view[self.id].until
    }

    pub fn check_waits(&self, settings: &Scenario) {
        let tip = self.rollback.next_tick().0;
        for (i, &peer) in IDS.iter().enumerate() {
            let waiting = i < settings.players.len()
                && i != self.id
                && !self.view[i].closed
                && tip >= self.view[i].until + settings.players[self.id].prediction;
            assert_eq!(self.rollback.waiting_for_input(peer), waiting);
        }
        assert!(!self.rollback.waiting_for_input(ggrsx::ClientId(u64::MAX)));
        assert_eq!(
            self.rollback.inputs_known_until(),
            Tick(known(&self.view, settings.players.len()))
        );
    }

    pub fn observe_publication(&mut self, updated: &View, reference: &Reference) {
        if let Some(work) = &mut self.work {
            work.invalidated |= work.batch.steps.iter().any(|step| {
                let n = step.snapshot_tick.0 - 1;
                step.inputs.clients.iter().any(|entry| {
                    let i = index(entry.client);
                    let stream = updated[i];
                    i != self.id
                        && ((stream.closed && n >= stream.until)
                            || (n < stream.until
                                && entry.input != reference.scripts[i].inputs[n as usize]))
                })
            });
        }
    }

    fn dispatch(
        &mut self,
        now: u64,
        update: LocalUpdate,
        expected: Expected,
        settings: &Scenario,
        coverage: &mut Coverage,
    ) {
        let latency = choice(settings.seed ^ (0x1234 + self.id as u64), now)
            % settings.players[self.id].poll_ms;
        let due = (now + latency).max(self.outbox.back().map_or(0, |m| m.due));
        coverage.delayed_local += u64::from(!self.outbox.is_empty());
        self.outbox.push_back(Mail {
            due,
            update,
            expected,
        });
    }

    pub fn issue(
        &mut self,
        now: u64,
        inbox: &mut Vec<NetworkUpdate<Controls>>,
        published: View,
        reference: &Reference,
        settings: &Scenario,
        coverage: &mut Coverage,
    ) {
        assert!(self.work.is_none());
        self.check_waits(settings);
        let tip = self.completed;
        assert_eq!(self.rollback.next_tick(), Tick(tip));
        assert_eq!(self.rollback.confirmed_until(), Tick(self.committed));
        let before = self.assigned();
        self.view = published;
        self.view[self.id].until = before;

        let script = &reference.scripts[self.id];
        let sample = &script.samples[tip as usize];
        let fresh = self.sampled == tip;
        // Changing our mind on a retry cannot change a scheduled assignment.
        let target = if fresh {
            sample.target
        } else {
            (sample.target + 1) % 128
        };
        self.rollback.set_target_input_delay(target).unwrap();
        assert_eq!(self.rollback.target_input_delay(), target);
        let mut collected = false;
        let Advance { assignments, batch } = self
            .rollback
            .advance_tick(inbox.drain(..), || {
                collected = true;
                sample.controls.clone()
            })
            .unwrap();
        assert_eq!(collected, fresh, "one sample per tip");
        self.sampled = tip + 1;
        self.view[self.id].until = sample.assigned_until;
        assert_eq!(assignments.is_some(), self.assigned() > before);
        if let Some(update) = assignments {
            self.dispatch(
                now,
                update,
                Expected::Assignment(self.assigned()),
                settings,
                coverage,
            );
        }
        coverage.padding += u64::from(before != 0 && self.assigned() > before + 1);
        coverage.skips += u64::from(fresh && self.assigned() == before);
        coverage.protected += u64::from(fresh && tip + target < before && self.assigned() > before);
        assert_eq!(
            self.rollback.effective_input_delay(),
            self.assigned() - tip - 1
        );

        let player = settings.players[self.id];
        let replay = u32::from(player.replay);
        let window = player.prediction.max(replay);
        let known = known(&self.view, settings.players.len());
        let end = tip + u32::from(tip < known + player.prediction);
        let settled = known.min(end);
        assert!(settled >= self.settled);
        assert_eq!(self.rollback.next_tick(), Tick(end));
        assert_eq!(
            self.rollback.confirmed_until(),
            Tick(settled.min(end.saturating_sub(replay)))
        );
        assert_eq!(self.rollback.rollback_window(), window as usize);
        assert_eq!(self.rollback.required_snapshot_count(), window as usize + 1);
        self.check_waits(settings);
        coverage.stalls += u64::from(tip == end);
        coverage.prediction = coverage.prediction.max(end - settled);

        let oldest = end.saturating_sub(window.max(1));
        assert!(
            self.rollback
                .local_inputs_since(Tick::ZERO)
                .eq((oldest..self.assigned()).map(|n| (Tick(n), &script.inputs[n as usize])))
        );
        assert_eq!(
            self.rollback.local_input(Tick(self.assigned() - 1)),
            Some(&script.inputs[self.assigned() as usize - 1])
        );

        // A better guess is not evidence against a prediction. Only an
        // actual value or a final end can require a correction.
        let correction = (self.committed..tip)
            .find(|&n| {
                let executed = self.snapshot(n + 1).inputs.as_ref().unwrap();
                executed.clients.iter().any(|entry| {
                    let i = index(entry.client);
                    let stream = self.view[i];
                    if n < stream.until {
                        entry.input != reference.scripts[i].inputs[n as usize]
                    } else {
                        stream.closed
                    }
                })
            })
            .unwrap_or(tip);
        assert!(correction >= self.settled);
        assert_eq!(
            batch.is_some(),
            correction < end,
            "omitted or gratuitous replay"
        );
        self.due = now + player.period_ms;
        if let Some(batch) = batch {
            let start = correction.min(tip.saturating_sub(replay));
            assert_eq!(batch.start, Tick(start));
            assert!(start >= self.committed);
            assert_eq!(batch.steps.len(), (end - start) as usize);
            for (step, n) in batch.steps.iter().zip(start..end) {
                assert_eq!(step.snapshot_tick, Tick(n + 1));
                if n < correction {
                    assert_eq!(
                        Some(&step.inputs),
                        self.snapshot(n + 1).inputs.as_ref(),
                        "unchanged replay {n}"
                    );
                } else {
                    assert_eq!(
                        step.inputs,
                        reference.forecast(&self.view, n),
                        "issued tick {n}"
                    );
                }
                let scheduled = settings.interval > 0 && (n + 1).is_multiple_of(settings.interval);
                assert_eq!(
                    step.needs_checksum,
                    scheduled || (player.verify && replay != 0)
                );
            }
            coverage.corrections_only += u64::from(end == tip);
            coverage.rollback = coverage.rollback.max(tip - correction);
            coverage.replay_correction += u64::from(start < correction && correction < tip);
            let duration =
                choice(settings.seed ^ (0x4567 + self.id as u64), now) % (player.worker_ms + 1);
            self.work = Some(Work {
                finish: now + duration,
                batch,
                correction,
                invalidated: false,
            });
        } else {
            // A stall means the prediction budget is exhausted. With no
            // other gate, learning more of the shortest stream would have
            // allowed another tick, so settlement cannot move on this retry.
            assert_eq!(settled, self.settled);
            self.publish(now, reference, settings, coverage);
        }
    }

    fn snapshot(&self, tick: u32) -> &Snapshot {
        &self.snapshots[(tick - self.committed) as usize]
    }

    pub fn finish(
        &mut self,
        now: u64,
        reference: &Reference,
        settings: &Scenario,
        coverage: &mut Coverage,
    ) {
        let Work {
            batch,
            correction,
            invalidated,
            ..
        } = self.work.take().unwrap();
        coverage.invalidated += u64::from(invalidated);
        let mut world = self.snapshot(batch.start.0).world;
        let mut results = Vec::new();
        for step in batch.steps {
            let n = step.snapshot_tick.0;
            world = play(world, &step.inputs);
            if step.needs_checksum {
                results.push((Tick(n), world));
            }
            if n <= self.completed {
                let old = self.snapshot(n);
                if n <= correction {
                    assert_eq!(old.world, world);
                    assert_eq!(old.inputs.as_ref(), Some(&step.inputs));
                }
                coverage.departure_corrections += u64::from(
                    old.inputs.as_ref().unwrap().membership_changes
                        != step.inputs.membership_changes,
                );
                coverage.replaced +=
                    u64::from(old.world != world && self.rollback.options().sync_test.verifies());
                self.snapshots[(n - self.committed) as usize] = Snapshot {
                    world,
                    inputs: Some(step.inputs),
                };
            } else {
                self.snapshots.push_back(Snapshot {
                    world,
                    inputs: Some(step.inputs),
                });
            }
        }
        if now.is_multiple_of(2) {
            results.reverse();
        }
        for (tick, value) in results {
            assert_eq!(self.rollback.submit_checksum(tick, value), None);
        }
        self.publish(now, reference, settings, coverage);
    }

    fn publish(
        &mut self,
        now: u64,
        reference: &Reference,
        settings: &Scenario,
        coverage: &mut Coverage,
    ) {
        let tip = self.rollback.next_tick().0;
        let settled = tip.min(known(&self.view, settings.players.len()));
        let mut reports = Vec::new();
        for n in self.settled..settled {
            let frame = reference.actual(n);
            let world = play(self.actual[n as usize], &frame);
            let snapshot = self.snapshot(n + 1);
            if let Err(problem) = snapshot.validate(&frame, world) {
                panic!(
                    "wrong {problem} at settled input {n}: {:?} vs {frame:?}, state {} vs {world}",
                    snapshot.inputs, snapshot.world
                );
            }
            self.actual.push(world);
            if settings.interval != 0 && (n + 1).is_multiple_of(settings.interval) {
                reports.push((n + 1, world));
            }
        }

        let progress = self.rollback.take_progress().unwrap();
        assert_eq!(
            progress.is_some(),
            tip != self.completed || !reports.is_empty()
        );
        assert!(self.rollback.take_progress().unwrap().is_none());
        if let Some(update) = progress {
            self.dispatch(
                now,
                update,
                Expected::Progress { tip, reports },
                settings,
                coverage,
            );
        }
        self.completed = tip;
        self.settled = settled;

        while self.committed < self.rollback.confirmed_until().0 {
            let n = self.committed;
            self.snapshots.pop_front().unwrap();
            coverage.evictions += 1;
            self.committed += 1;
            let frame = self.snapshots[0].inputs.take().unwrap();
            assert_eq!(frame, reference.actual(n));
            assert_eq!(self.snapshots[0].world, self.actual[n as usize + 1]);
            for entry in frame.clients {
                if let Some(shot) = entry.input.shot {
                    assert!(self.shots.insert((entry.client, shot)));
                }
            }
        }
        assert_eq!(self.snapshots.len(), (tip - self.committed + 1) as usize);
        assert!(self.snapshots.len() <= self.rollback.required_snapshot_count());
    }
}

/// Mutate a completed step retained for replay. Its checksum agrees with the
/// mutated version, so only an independent history can find these mistakes.
#[test]
fn checks_the_world_even_when_every_network_checksum_is_disabled() {
    use super::mesh::Mesh;

    let mut settings = Scenario::fixed(2, 0);
    settings.players[0].replay = 1;
    let mut mesh = Mesh::new(settings);
    mesh.remove(1, ggrsx::Departure::Lost);
    mesh.turn(0);
    let expected = mesh.reference.actual(0);
    let world = play(0, &expected);
    let original = mesh.nodes[0].game.snapshot(1);
    assert_eq!(original.validate(&expected, world), Ok(()));
    let mut frame = original.inputs.clone().unwrap();
    assert_eq!(frame.clients[0].input.shot.take(), Some(0));
    let lost_command = Snapshot {
        world: play(0, &frame),
        inputs: Some(frame),
    };
    assert_eq!(lost_command.validate(&expected, world), Err("controls"));

    let mut frame = original.inputs.clone().unwrap();
    assert_eq!(
        frame.membership_changes.pop(),
        Some(ggrsx::MembershipChange::Left(IDS[1]))
    );
    let lost_end = Snapshot {
        world: play(0, &frame),
        inputs: Some(frame),
    };
    assert_eq!(lost_end.validate(&expected, world), Err("membership"));
}
