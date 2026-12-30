//! The game sees facts only at a worker handoff. The reference sees the
//! scripted local timelines and irrevocable decisions, never a batch.

use super::super::model::{Controls, Script, Stream, play};
use super::super::scenario::{IDS, Scenario};
use ggrsx::*;
use std::collections::{BTreeMap, BTreeSet, VecDeque};

/// One independent script per connection, including a fresh one after a return.
pub(super) struct Player {
    pub id: ClientId,
    pub serial: u64,
    pub policy: Admission,
    pub script: Script,
    // The reference raises the first effective delay to cover promised
    // defaults. The driver still requests the original, possibly lower value.
    requested: u32,
    pub marker: Option<u32>,
    pub applied: bool,
    pub start: Option<u32>,
    pub end: Option<u32>,
    pub assigned: u32,
}

impl Player {
    pub fn new(
        settings: &Scenario,
        seat: usize,
        serial: u64,
        policy: Admission,
        initial: bool,
    ) -> Self {
        let mut script = Script::new(settings, seat, 1024);

        // The very first transmitted sample must be recognizable even when
        // this ID was also present in the imported snapshot.
        let first = &mut script.samples[0];
        let requested = first.target;
        first.target = first.target.max(policy.prefix.into());
        first.controls.number = serial as u32 * 100_000;
        first.controls.shot = Some(0);
        for sample in &mut script.samples {
            if let Some(n) = &mut sample.controls.shot {
                *n += serial as u32 * 10_000;
            }
        }
        script.plan();
        Self {
            id: IDS[seat],
            serial,
            policy,
            script,
            requested,
            marker: None,
            applied: initial,
            start: initial.then_some(0),
            end: None,
            assigned: 0,
        }
    }

    pub fn first(&self) -> u32 {
        self.start.unwrap() + u32::from(self.policy.prefix)
    }

    pub fn input(&self, n: u32) -> &Controls {
        &self.script.inputs[(n - self.start.unwrap()) as usize]
    }
}

#[derive(Default)]
pub(super) struct History {
    pub players: Vec<Player>,
    pub pending: Option<(usize, u32)>,
}

impl History {
    pub fn key(&self, id: ClientId, serial: u64) -> usize {
        self.players
            .iter()
            .position(|p| (p.id, p.serial) == (id, serial))
            .unwrap()
    }

    pub fn latest(&self, id: ClientId) -> usize {
        self.players.iter().rposition(|p| p.id == id).unwrap()
    }

    fn announce(&mut self, at: u32) -> Option<usize> {
        let (i, latest) = self.pending.take()?;
        if at > latest {
            return None;
        }
        let p = &self.players[i];
        let join = at + u32::from(p.policy.lead);
        for old in &self.players[..i] {
            if old.id == p.id && old.start.is_some() {
                assert!(old.end.unwrap() < join, "missing absence on return");
            }
        }
        let p = &mut self.players[i];
        assert!(p.marker.replace(at).is_none());
        p.start = Some(join);
        p.assigned = p.first();
        Some(i)
    }

    pub fn marker(&self, n: u32) -> Option<usize> {
        self.players.iter().position(|p| p.marker == Some(n))
    }

    /// Evaluate either an omniscient frame or the prediction that can be
    /// made at this particular worker's most recent inbox boundary.
    fn frame(&self, n: u32, view: Option<&BTreeMap<usize, Stream>>) -> TickInputs<Controls> {
        let mut changes = Vec::new();
        let mut clients = BTreeMap::new();
        for (i, p) in self.players.iter().enumerate() {
            let Some(start) = p.start else { continue };
            if n < start {
                continue;
            }
            let stream = match view {
                Some(v) => match v.get(&i) {
                    Some(s) => *s,
                    None => continue,
                },
                None => Stream {
                    until: p.end.unwrap_or(p.assigned),
                    closed: p.end.is_some(),
                },
            };
            if stream.closed && n >= stream.until {
                if n == stream.until && (n > start || p.marker.is_none()) {
                    changes.push(MembershipChange::Left(p.id));
                }
                continue;
            }
            if n == start && p.marker.is_some() {
                changes.push(MembershipChange::Joined(p.id));
            }
            let input = if n < stream.until {
                p.input(n).clone()
            } else {
                assert!(view.is_some(), "confirmed unassigned {i} at {n}");
                if stream.until == start {
                    Controls::default()
                } else {
                    let last = p.input(stream.until - 1);
                    Controls {
                        number: last.number + 1,
                        held: last.held,
                        shot: None,
                    }
                }
            };
            // A newer announcement can overtake an older end. The newer
            // interval owns the ID even in that speculative frame.
            let replaced = clients.insert(p.id, input);
            assert!(replaced.is_none() || view.is_some());
        }
        changes.sort_by_key(|c| match c {
            MembershipChange::Joined(id) | MembershipChange::Left(id) => *id,
        });
        TickInputs {
            membership_changes: changes,
            clients: clients
                .into_iter()
                .map(|(client, input)| ClientInput { client, input })
                .collect(),
        }
    }
}

// Keep the scripted announcement with its opaque assignment until the
// network worker takes it. Issuing it opens the authority game only.
pub(super) struct Handoff {
    update: LocalUpdate,
    marker: Option<usize>,
}

impl Handoff {
    pub fn apply(self, h: &mut History, net: &mut Network<Controls>) {
        net.apply(self.update);
        if let Some(i) = self.marker {
            assert!(!h.players[i].applied);
            h.players[i].applied = true;
        }
    }
}

struct Save {
    state: u128,
    inputs: Option<TickInputs<Controls>>,
}

pub(super) struct Game {
    pub rollback: Rollback<Controls>,
    requested: Options,
    seed: u32,
    tip: u32,
    settled: u32,
    pub confirmed: u32,
    pub sampled: u32,
    pub reports: VecDeque<(u32, u128)>,
    history_limit: Option<u32>,
    view: BTreeMap<usize, Stream>,
    ring: VecDeque<Save>,
    // Only the oracle keeps old results. The rollback game must actually
    // restore from its bounded ring, including during accelerated replay.
    pub actual: Vec<u128>,
    pub(super) effects: BTreeSet<(ClientId, u32)>,
    pub corrections: u32,
    pub stalls: u32,
    pub replayed: u32,
    pub prior_self: u32,
    pub skipped: u32,
}

impl Game {
    pub fn new(
        rollback: Rollback<Controls>,
        origin: (u32, u128),
        history: &History,
        learner: bool,
        requested: Options,
    ) -> Self {
        let (seed, state) = origin;
        let actual = rollback.options();
        assert_eq!(actual.max_prediction, requested.max_prediction);
        assert_eq!(actual.sync_test, requested.sync_test);
        assert_eq!(actual.checksum_interval, requested.checksum_interval);
        assert_eq!(rollback.next_tick(), Tick(seed));
        assert_eq!(rollback.confirmed_until(), Tick(seed));
        assert_eq!(rollback.catching_up(), learner);
        let mut view = BTreeMap::new();
        for (i, p) in history.players.iter().enumerate() {
            if p.start.is_some()
                && p.marker.is_none_or(|m| m < seed)
                && p.end.is_none_or(|e| e >= seed)
            {
                view.insert(
                    i,
                    Stream {
                        until: seed.max(p.first()),
                        closed: false,
                    },
                );
            }
        }
        Self {
            rollback,
            requested,
            seed,
            tip: seed,
            settled: seed,
            confirmed: seed,
            sampled: 0,
            reports: VecDeque::new(),
            history_limit: learner.then_some(seed),
            view,
            ring: VecDeque::from([Save {
                state,
                inputs: None,
            }]),
            actual: vec![state],
            effects: BTreeSet::new(),
            corrections: 0,
            stalls: 0,
            replayed: 0,
            prior_self: 0,
            skipped: 0,
        }
    }

    pub fn tip(&self) -> u32 {
        self.tip
    }

    pub fn pin(&self) -> (u32, u128) {
        (self.confirmed, self.ring.front().unwrap().state)
    }

    pub fn verify_effects(&self, h: &History, me: usize) {
        let mut expected = BTreeSet::new();
        let start = h.players[me].start.unwrap();
        for source in &h.players {
            let Some(join) = source.start else { continue };
            let through = source.end.unwrap_or(source.assigned).min(self.confirmed);
            for tick in join.max(start)..through {
                if let Some(shot) = source.input(tick).shot {
                    assert!(expected.insert((source.id, shot)));
                }
            }
        }
        assert_eq!(
            self.effects, expected,
            "missing shot or replayed historical effect on {me}"
        );
    }

    fn open(&mut self, i: usize, h: &History) {
        assert!(
            self.view
                .insert(
                    i,
                    Stream {
                        until: h.players[i].first(),
                        closed: false
                    }
                )
                .is_none()
        );
    }

    fn incorporate(&mut self, h: &History, inbox: &[NetworkUpdate<Controls>]) -> u32 {
        let mut correction = self.tip;
        for fact in inbox {
            match fact.view() {
                Update::Inputs {
                    client,
                    start,
                    values,
                } => {
                    let (&i, s) = self
                        .view
                        .iter_mut()
                        .rev()
                        .find(|(i, s)| {
                            h.players[**i].id == client && !s.closed && s.until == start.0
                        })
                        .expect("duplicate or nonconsecutive publication");
                    let p = &h.players[i];
                    assert!(!values.is_empty());
                    s.until += values.len() as u32;
                    assert!(s.until <= p.assigned);
                    let mut decisions = fact.activations();
                    for (n, value) in (start.0..s.until).zip(values) {
                        assert_eq!(value, p.input(n));
                        if i == 0
                            && let Some(j) = h.marker(n)
                        {
                            let joined = &h.players[j];
                            assert_eq!(
                                decisions.next(),
                                Some((
                                    joined.id,
                                    Tick(n),
                                    Tick(joined.start.unwrap()),
                                    Tick(joined.first())
                                ))
                            );
                            self.open(j, h);
                            correction = correction.min(n);
                        }
                    }
                    assert_eq!(decisions.next(), None);
                }
                Update::Left { client, end } => {
                    let (_, s) = self
                        .view
                        .iter_mut()
                        .find(|(i, s)| {
                            h.players[**i].id == client
                                && h.players[**i].end == Some(end.0)
                                && !s.closed
                        })
                        .expect("end without a recovery decision");
                    assert_eq!(s.until, end.0);
                    s.closed = true;
                    correction = correction.min(end.0);
                }
                Update::Through(t) => {
                    assert_eq!(self.history_limit, Some(t.0 - 1));
                    self.history_limit = Some(t.0);
                }
                Update::Live => assert!(self.history_limit.take().is_some()),
                Update::Admitted { .. } => (),
            }
        }
        // Compare only newly established facts. A guess for the next missing
        // input changing is not itself a reason to restore a snapshot.
        for n in self.settled..correction {
            let old = self.ring[(n + 1 - self.confirmed) as usize]
                .inputs
                .as_ref()
                .unwrap();
            for entry in &old.clients {
                if let Some((&i, s)) = self.view.iter().rev().find(|(i, _)| {
                    let p = &h.players[**i];
                    p.id == entry.client && p.start.unwrap() <= n
                }) && n < s.until
                    && entry.input != *h.players[i].input(n)
                {
                    return n;
                }
            }
        }
        correction
    }

    pub fn attempt(
        &mut self,
        me: usize,
        h: &mut History,
        inbox: Vec<NetworkUpdate<Controls>>,
        net: &mut Network<Controls>,
        deferred: Option<&mut Vec<Handoff>>,
    ) -> bool {
        let correction = self.incorporate(h, &inbox);
        assert!(correction >= self.settled);
        let local = self.view.get(&me).map(|_| h.players[me].start.unwrap());
        let fresh = local.is_some_and(|j| self.tip == j + self.sampled);
        let p = &h.players[me];
        let wanted = &p.script.samples[self.sampled as usize];
        if fresh {
            let target = if self.sampled == 0 && p.marker.is_some() {
                p.requested
            } else {
                wanted.target
            };
            self.rollback.set_target_input_delay(target).unwrap();
            assert_eq!(self.rollback.target_input_delay(), target);
        }

        let mut called = false;
        let Advance { assignments, batch } = self
            .rollback
            .advance_tick(inbox, || {
                called = true;
                wanted.controls.clone()
            })
            .unwrap();
        assert_eq!(called, fresh, "sample at {} on {}", self.tip, me);
        assert_eq!(self.rollback.local_start().map(|t| t.0), local);

        let begin = p.assigned;
        let mut deferred = deferred;
        if fresh {
            self.sampled += 1;
            let until = local.unwrap() + wanted.assigned_until;
            assert_eq!(assignments.is_some(), until > begin);
            self.skipped += u32::from(until == begin);
            assert_eq!(self.rollback.effective_input_delay(), until - self.tip - 1);
            self.view.get_mut(&me).unwrap().until = until;
            h.players[me].assigned = until;
        } else {
            assert!(assignments.is_none());
        }

        if let Some(a) = assignments {
            let marker = if me == 0 { h.announce(begin) } else { None };
            if let Some(i) = marker {
                self.open(i, h);
            }
            let handoff = Handoff { update: a, marker };
            if let Some(q) = &mut deferred {
                q.push(handoff);
            } else {
                handoff.apply(h, net);
            }
        }

        let distance = match self.requested.sync_test {
            SyncTest::Disabled => 0,
            SyncTest::Replay { distance, .. } => u32::from(distance.get()),
        };
        let known = self
            .view
            .values()
            .filter(|s| !s.closed)
            .map(|s| s.until)
            .chain(self.history_limit)
            .min()
            .unwrap();
        assert_eq!(self.rollback.inputs_known_until(), Tick(known));
        let budget = if local.is_none() {
            0
        } else {
            self.requested.max_prediction
        };
        let moves = self.tip < known + budget;
        let end = self.tip + u32::from(moves);
        self.stalls += u32::from(!moves);
        assert_eq!(self.rollback.next_tick(), Tick(end));
        assert_eq!(self.rollback.catching_up(), local.is_none_or(|j| end < j));

        let settled = known.min(end);
        let confirmed = settled.min(end.saturating_sub(distance)).max(self.seed);
        assert_eq!(self.rollback.confirmed_until(), Tick(confirmed));
        let window = self.requested.max_prediction.max(distance);
        assert_eq!(self.rollback.required_snapshot_count(), 1 + window as usize);
        let p = &h.players[me];
        let oldest = local
            .unwrap_or(p.assigned)
            .max(end.saturating_sub(window.max(1)));
        assert!(
            self.rollback
                .local_inputs_since(Tick::ZERO)
                .eq((oldest..p.assigned).map(|n| (Tick(n), p.input(n))))
        );
        for id in IDS {
            let waiting = self.view.iter().any(|(&i, s)| {
                i != me
                    && h.players[i].id == id
                    && !s.closed
                    && end >= s.until + self.requested.max_prediction
            });
            assert_eq!(self.rollback.waiting_for_input(id), waiting);
        }

        self.execute(me, h, batch, end, correction, distance);
        self.settle(me, h, local, settled, confirmed);
        self.tip = end;
        assert_eq!(self.ring.len(), (end - confirmed + 1) as usize);
        assert!(self.ring.len() <= self.rollback.required_snapshot_count());

        if let Some(progress) = self.rollback.take_progress().unwrap() {
            if let Some(q) = deferred {
                q.push(Handoff {
                    update: progress,
                    marker: None,
                });
            } else {
                net.apply(progress);
            }
        }
        assert!(self.rollback.take_progress().unwrap().is_none());
        moves
    }

    fn execute(
        &mut self,
        me: usize,
        h: &History,
        batch: Option<SimulationBatch<Controls>>,
        end: u32,
        correction: u32,
        distance: u32,
    ) {
        assert_eq!(batch.is_some(), correction < end);
        if let Some(batch) = batch {
            let from = correction
                .min(self.tip.saturating_sub(distance))
                .max(self.seed);
            assert!(from >= self.confirmed);
            assert_eq!(batch.start, Tick(from));
            assert_eq!(batch.steps.len(), (end - from) as usize);
            self.corrections += u32::from(correction < self.tip);
            self.replayed += self.tip - from;

            let mut world = self.ring[(from - self.confirmed) as usize].state;
            for (n, step) in (from..end).zip(batch.steps) {
                assert_eq!(step.snapshot_tick, Tick(n + 1));
                let index = (n + 1 - self.confirmed) as usize;
                if n < correction {
                    assert_eq!(Some(&step.inputs), self.ring[index].inputs.as_ref());
                } else {
                    assert_eq!(
                        step.inputs,
                        h.frame(n, Some(&self.view)),
                        "worker {me} tick {n}"
                    );
                }

                world = play(world, &step.inputs);
                let scheduled = self
                    .requested
                    .checksum_interval
                    .is_some_and(|c| (n + 1).is_multiple_of(c.get()));
                assert_eq!(
                    step.needs_checksum,
                    scheduled
                        || matches!(
                            self.requested.sync_test,
                            SyncTest::Replay { verify: true, .. }
                        )
                );
                if step.needs_checksum {
                    assert_eq!(
                        self.rollback.submit_checksum(step.snapshot_tick, world),
                        None
                    );
                }

                let save = Save {
                    state: world,
                    inputs: Some(step.inputs),
                };
                if index == self.ring.len() {
                    self.ring.push_back(save);
                } else {
                    self.ring[index] = save;
                }
            }
        }
    }

    fn settle(&mut self, me: usize, h: &History, local: Option<u32>, settled: u32, confirmed: u32) {
        // Validate actual results as soon as predictions settle. Reports
        // may leave before the deliberate replay window releases effects.
        for n in self.settled..settled {
            let expected = h.frame(n, None);
            let state = play(*self.actual.last().unwrap(), &expected);
            let save = &self.ring[(n + 1 - self.confirmed) as usize];
            assert_eq!(save.inputs.as_ref(), Some(&expected), "settled {n} on {me}");
            assert_eq!(save.state, state);
            self.actual.push(state);
            if me != 0
                && self.history_limit.is_none()
                && self
                    .requested
                    .checksum_interval
                    .is_some_and(|c| (n + 1).is_multiple_of(c.get()))
            {
                self.reports.push_back((n + 1, state));
                if self.reports.len() > 128 {
                    self.reports.pop_front();
                }
            }
        }

        for n in self.confirmed..confirmed {
            self.ring.pop_front().unwrap();
            let save = self.ring.front_mut().unwrap();
            let frame = save.inputs.take().unwrap();
            assert_eq!(frame, h.frame(n, None));
            assert_eq!(save.state, self.actual[(n + 1 - self.seed) as usize]);
            if local.is_some_and(|j| n >= j) {
                for client in frame.clients {
                    if let Some(shot) = client.input.shot {
                        assert!(self.effects.insert((client.client, shot)));
                    }
                }
            } else if frame.clients.iter().any(|c| c.client == h.players[me].id) {
                self.prior_self += 1;
            }
        }

        self.confirmed = confirmed;
        self.settled = settled;
    }
}
