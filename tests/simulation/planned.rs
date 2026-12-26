//! Four machines with distinct, numbered commands. A reliable link can be
//! blocked for several resend windows without blocking gameplay on the mesh.

use super::{model::Controls, scenario::choice};
use ggrsx::{
    ClientId, Departure, Event, KickError, MembershipChange, Options, Session, TickInputs,
};
use hegel::{TestCase, generators as gs};
use std::{collections::BTreeSet, num::NonZeroU32, time::Duration};

// The authority is first in the mesh but last in simulation order.
const A: ClientId = ClientId(71);
const B: ClientId = ClientId(1);
const C: ClientId = ClientId(2);
const D: ClientId = ClientId(0);
const IDS: [ClientId; 4] = [A, B, C, D];

fn index(id: ClientId) -> usize {
    IDS.iter().position(|&peer| peer == id).unwrap()
}

fn command(id: ClientId, n: u32) -> Controls {
    Controls {
        number: id.0 as u32 * 1000 + n + 1,
        shot: Some(n),
        held: n.is_multiple_of(2),
    }
}

// Each script can increase delay once, either at startup or during play.
#[derive(Clone, Copy, Default)]
struct Delay {
    first_sample: u32,
    amount: u32,
}

impl Delay {
    fn expected(self, id: ClientId, tick: u32) -> Controls {
        if tick < self.first_sample {
            command(id, tick)
        } else if tick < self.first_sample + self.amount {
            // Padding repeats held movement, never a counter or shot.
            Controls {
                held: self.first_sample > 0 && (self.first_sample - 1).is_multiple_of(2),
                ..Controls::default()
            }
        } else {
            command(id, tick - self.amount)
        }
    }
}

struct Machine {
    session: Session<Controls>,
    game: Vec<TickInputs<Controls>>,
    committed: u32,
    samples: u32,
    shots: BTreeSet<(ClientId, u32)>,
    closed: bool,
    notices: Vec<(ClientId, Option<Departure>)>,
}

impl Machine {
    fn new(id: ClientId, options: Options) -> Self {
        Self {
            session: Session::new(id, A, IDS.into_iter().filter(|&other| other != id), options)
                .unwrap(),
            game: vec![],
            committed: 0,
            samples: 0,
            shots: BTreeSet::new(),
            closed: false,
            notices: vec![],
        }
    }

    fn advance(&mut self, id: ClientId, ends: &[u32; 4], delays: &[Delay; 4]) {
        let tip = self.session.next_tick().0;
        let batch = self
            .session
            .advance_tick(|| {
                assert_eq!(self.samples, tip, "sampled twice or skipped an active tick");
                self.samples += 1;
                command(id, tip)
            })
            .unwrap();
        if let Some(batch) = batch {
            assert!(batch.start.0 >= self.committed);
            self.game.truncate(batch.start.0 as usize);
            for step in batch.steps {
                if step.needs_checksum {
                    // The checksum test introduces two isolated disagreements:
                    // B before release and the authority after release.
                    let wrong = matches!((id, step.snapshot_tick.0), (B, 5) | (A, 30));
                    self.session
                        .submit_checksum(step.snapshot_tick, u128::from(wrong));
                }
                self.game.push(step.inputs);
                assert_eq!(step.snapshot_tick.0 as usize, self.game.len());
            }
        }

        let until = self.session.confirmed_until().0;
        assert!(until >= self.committed);
        for n in self.committed..until {
            let tick = &self.game[n as usize];
            let active = [D, B, C, A]
                .into_iter()
                .filter(|&peer| ends[index(peer)] > n);
            let changes = [D, B, C, A]
                .into_iter()
                .filter(|&peer| ends[index(peer)] == n)
                .map(MembershipChange::Left);
            assert!(
                tick.membership_changes.iter().copied().eq(changes),
                "{id:?} tick {n}: {tick:?} ends {ends:?}"
            );
            assert!(tick.clients.iter().map(|entry| entry.client).eq(active));
            for entry in &tick.clients {
                let expected = delays[index(entry.client)].expected(entry.client, n);
                assert_eq!(entry.input, expected);
                if let Some(shot) = entry.input.shot {
                    assert!(
                        self.shots.insert((entry.client, shot)),
                        "repeated shot at tick {n}"
                    );
                }
            }
        }
        self.committed = until;
    }
}

struct Mesh {
    machines: [Machine; 4],
    ends: [u32; 4],
    frame: u64,
    delays: [Delay; 4],
    disagreements: Vec<(u32, ClientId, ClientId)>,
    blocked: Vec<(ClientId, ClientId)>,
}

impl Mesh {
    fn new(prediction: u32) -> Self {
        Self::with_options(Options {
            max_prediction: prediction,
            target_bytes: 64,
            ..Options::default()
        })
    }

    fn with_options(options: Options) -> Self {
        Self {
            machines: IDS.map(|id| Machine::new(id, options)),
            ends: [u32::MAX; 4],
            frame: 0,
            delays: [Delay::default(); 4],
            disagreements: vec![],
            blocked: vec![],
        }
    }

    fn increase_delay(&mut self, id: ClientId, amount: u32) {
        let i = index(id);
        assert_eq!(self.delays[i].amount, 0);
        self.delays[i] = Delay {
            first_sample: self.machines[i].samples,
            amount,
        };
        self.machines[i]
            .session
            .set_target_input_delay(amount)
            .unwrap();
    }

    fn kick_pair(&mut self, earlier: ClientId, later: ClientId) {
        self.machines[0].session.kick(earlier).unwrap();
        self.machines[0].session.kick(later).unwrap();
        self.ends[index(earlier)] = 2;
        self.ends[index(later)] = 3;
    }

    fn control(&mut self, source: usize, dest: usize) {
        while let Some(bytes) = self.machines[source].session.pop_reliable(IDS[dest]) {
            self.machines[dest]
                .session
                .receive_reliable(IDS[source], &bytes);
        }
    }

    fn notices(&mut self) {
        for (index, machine) in self.machines.iter_mut().enumerate() {
            while let Some(event) = machine.session.pop_event().unwrap() {
                match event {
                    Event::Released { client, reason } => {
                        machine.notices.push((client, Some(reason)));
                        if client == IDS[index] {
                            machine.closed = true;
                            // TCP EOF can follow the last complete frame in one poll.
                            machine.session.connection_lost(A);
                        }
                    }
                    Event::Disconnected(client) => machine.notices.push((client, None)),
                    Event::Desync {
                        tick,
                        first,
                        second,
                    } => {
                        assert_eq!(IDS[index], A);
                        assert!(machine.session.options().checksum_interval.is_some());
                        let (wrong, other) = if first.1 == 1 {
                            (first, second)
                        } else {
                            (second, first)
                        };
                        assert_eq!((wrong.1, other.1), (1, 0));
                        self.disagreements.push((tick.0, wrong.0, other.0));
                    }
                    other => panic!("unexpected notice {other:?}"),
                }
            }
        }
    }

    fn step(&mut self, faults: Option<u64>, reliable: impl Fn(usize, usize) -> bool) {
        self.frame += 1;
        let now = Duration::from_millis(self.frame * 16);
        let mut packets = vec![];
        for (i, machine) in self.machines.iter_mut().enumerate() {
            if machine.closed {
                continue;
            }
            machine.session.handle_timeout(now);
            machine.advance(IDS[i], &self.ends, &self.delays);
            while let Some(packet) = machine.session.pop_datagram() {
                packets.push((i, packet));
            }
        }
        if faults.is_some_and(|seed| choice(seed, self.frame) & 1 != 0) {
            packets.reverse();
        }
        for (seq, (i, packet)) in packets.into_iter().enumerate() {
            let j = index(packet.destination);
            if self.machines[j].closed || self.blocked.contains(&(IDS[i], IDS[j])) {
                continue;
            }
            let roll = faults.map_or(5, |seed| choice(seed ^ self.frame, seq as u64) % 10);
            if roll >= 3 {
                for _ in 0..=usize::from(roll == 9) {
                    self.machines[j]
                        .session
                        .receive_datagram(now, IDS[i], &packet.bytes);
                }
            }
        }
        for i in 1..4 {
            if self.machines[i].closed {
                continue;
            }
            if reliable(i, 0) {
                self.control(i, 0);
            }
            if reliable(0, i) {
                self.control(0, i);
            }
        }
        self.notices();
    }

    // The authority stops the affected routes, then the reliable prepares
    // reach every surviving worker before its next advance.
    fn lose(&mut self, lost: &[usize]) {
        for &i in lost {
            self.machines[i].closed = true;
            self.machines[0].session.connection_lost(IDS[i]);
        }
        let frozen = self
            .machines
            .iter()
            .filter(|m| !m.closed)
            .map(|m| m.committed)
            .max()
            .unwrap();
        for &i in lost {
            self.ends[i] = self.ends[i].min(frozen);
        }
        for i in 1..4 {
            if !self.machines[i].closed {
                self.control(0, i);
            }
        }
    }

    fn heal(&mut self) {
        let goal = self
            .machines
            .iter()
            .map(|m| m.session.next_tick().0)
            .max()
            .unwrap()
            + 96;
        for _ in 0..400 {
            self.step(None, |_, _| true);
            if self
                .machines
                .iter()
                .all(|m| m.closed || m.committed >= goal)
            {
                break;
            }
        }
        for (i, machine) in self.machines.iter().enumerate() {
            assert_eq!(machine.closed, self.ends[i] != u32::MAX);
            if !machine.closed {
                assert!(machine.committed >= goal);
            }
        }
    }
}

#[test]
fn delayed_release_and_another_loss_do_not_reinstate_ack_obligations() {
    let mut mesh = Mesh::new(8);
    mesh.machines[0].session.kick(D).unwrap();
    mesh.ends[3] = 2;
    for _ in 0..480 {
        mesh.step(None, |i, j| (i, j) != (0, 1));
    }
    assert!(mesh.machines[3].closed);
    assert!(mesh.machines[1].notices.is_empty());
    assert!(mesh.machines[1].committed > 460);
    assert!(mesh.machines[1].session.network_stats(D).is_none());
    mesh.lose(&[2]);
    mesh.heal();
    for machine in &mesh.machines[..2] {
        assert_eq!(machine.notices, [(D, Some(Departure::Kicked)), (C, None)]);
    }
}

#[test]
fn an_unreleased_guest_can_freeze_far_beyond_its_last_input() {
    let mut mesh = Mesh::new(0);
    mesh.machines[0].session.kick(D).unwrap();
    mesh.ends[3] = 2;
    for _ in 0..620 {
        mesh.step(None, |_, _| false);
    }
    assert_eq!(mesh.machines[3].samples, 2);
    assert!(mesh.machines.iter().all(|m| m.committed > 290));
    mesh.lose(&[2]);
    mesh.heal();
    assert_eq!(
        mesh.machines[3].notices,
        [(C, None), (D, Some(Departure::Kicked))]
    );
}

#[test]
fn recovery_does_not_request_post_departure_inputs() {
    let mut mesh = Mesh::new(8);
    mesh.machines[0].session.kick(D).unwrap();
    mesh.ends[3] = 2;
    for _ in 0..35 {
        mesh.step(None, |_, _| false);
    }
    assert!(mesh.machines.iter().all(|m| m.committed > 30));
    assert_eq!(mesh.machines[3].samples, 2);
    mesh.lose(&[2, 3]);
    assert!(mesh.ends[2] > 30);
    assert_eq!(mesh.ends[3], 2);
    mesh.heal();
}

#[hegel::test]
fn overlapping_departures_under_loss(tc: TestCase) {
    let seed = tc.draw(gs::integers::<u64>());
    let prediction = tc.draw(gs::integers::<u32>().max_value(12));
    let warmup = tc.draw(gs::integers::<u32>().max_value(12));
    let before_loss = tc.draw(gs::integers::<u32>().max_value(60));
    let [early, late] = if tc.draw(gs::booleans()) {
        [C, D]
    } else {
        [D, C]
    };
    let failure = tc.draw(gs::integers::<u32>().max_value(3));
    let mut mesh = Mesh::new(prediction);
    let delay = tc.draw(gs::integers::<u32>().max_value(16));
    mesh.increase_delay(A, delay);
    mesh.increase_delay(early, tc.draw(gs::integers::<u32>().max_value(8)));
    for _ in 0..warmup {
        mesh.step(None, |_, _| true);
    }

    // Even on a stalled retry, decisions begin at the first unassigned input.
    let samples = mesh.machines[0].samples;
    let first = if samples == 0 { 0 } else { samples + delay };
    mesh.machines[index(early)].session.leave();
    mesh.control(index(early), 0);
    mesh.machines[0].session.kick(late).unwrap();
    mesh.ends[index(early)] = first + 2;
    mesh.ends[index(late)] = first + 3;
    for _ in 0..before_loss {
        mesh.step(Some(seed), |_, _| false);
    }

    // A lost request vacates its slot only if no new sample has assigned
    // that tick. Every sample in this script contains a non-skippable shot.
    if failure & 1 != 0 && mesh.machines[0].samples == samples {
        mesh.ends[index(late)] = first + 2;
        tc.event("first request cancelled before assignment");
    }
    if early > late {
        tc.event("larger client ID scheduled first");
    }
    match failure {
        1 => mesh.lose(&[index(early)]),
        2 => mesh.lose(&[index(late)]),
        3 => mesh.lose(&[index(late), index(early)]),
        _ => {}
    }
    mesh.heal();
    for machine in &mesh.machines[..2] {
        assert_eq!(machine.notices.len(), 2);
        assert!(
            machine
                .notices
                .contains(&(early, (failure & 1 == 0).then_some(Departure::Left)))
        );
        assert!(
            machine
                .notices
                .contains(&(late, (failure & 2 == 0).then_some(Departure::Kicked)))
        );
    }
}

#[test]
fn only_the_authority_can_kick_and_its_leave_ends_every_session() {
    let mut mesh = Mesh::new(0);
    assert_eq!(
        mesh.machines[1].session.kick(C),
        Err(KickError::NotAuthority)
    );
    assert_eq!(
        mesh.machines[0].session.kick(A),
        Err(KickError::NotActiveGuest(A))
    );
    mesh.machines[0].session.leave();
    for i in 1..4 {
        mesh.control(0, i);
    }
    for m in &mut mesh.machines {
        m.session.connection_lost(A);
        assert!(matches!(
            m.session.pop_event().unwrap(),
            Some(Event::SessionEnded)
        ));
        assert!(m.session.advance_tick(|| unreachable!()).unwrap().is_none());
        assert!(m.session.next_timeout().is_none());
    }
}

#[test]
fn host_end_overtakes_a_scheduled_guests_release() {
    let mut mesh = Mesh::new(8);
    mesh.machines[0].session.kick(D).unwrap();
    mesh.ends[3] = 2;
    for _ in 0..8 {
        mesh.step(None, |_, _| false);
    }
    assert_eq!(mesh.machines[3].samples, 2);
    mesh.machines[0].session.leave();
    mesh.control(0, 3);
    mesh.machines[3].session.connection_lost(A);
    assert!(matches!(
        mesh.machines[3].session.pop_event().unwrap(),
        Some(Event::SessionEnded)
    ));
}

#[test]
fn recovery_can_overtake_the_decision_and_all_of_the_departing_inputs() {
    let mut mesh = Mesh::new(16);
    mesh.machines[0].session.kick(D).unwrap();
    mesh.ends[3] = 2;
    mesh.blocked = vec![(A, B), (D, B)];
    for _ in 0..10 {
        mesh.step(None, |_, _| false);
    }
    assert_eq!(mesh.machines[1].committed, 0);
    assert!(mesh.machines[0].committed > 2);
    assert_eq!(mesh.machines[3].samples, 2);
    mesh.lose(&[3]);
    for _ in 0..4 {
        mesh.step(None, |_, _| true);
    }
    assert!(!mesh.machines[1].session.recovering());
    mesh.blocked.clear();
    mesh.heal();
    assert_eq!(mesh.machines[1].notices, [(D, None)]);
}

#[test]
fn later_departure_needs_the_earlier_inputs_but_not_the_reverse() {
    for prediction in [0, 8] {
        for (earlier, later) in [(D, C), (C, D)] {
            let mut mesh = Mesh::new(prediction);
            mesh.kick_pair(earlier, later);

            // Lockstep needs tick zero before both guests can sample tick
            // one. With prediction, withhold both of the earlier inputs.
            if prediction == 0 {
                mesh.step(None, |_, _| true);
            }
            mesh.blocked.push((earlier, later));
            for _ in 0..2 {
                mesh.step(None, |_, _| true);
            }
            assert_eq!(mesh.machines[index(later)].samples, 2);

            // The earlier guest has inputs 0 and 1 but must never need 2.
            mesh.blocked.push((later, earlier));
            for _ in 0..10 {
                mesh.step(None, |_, _| true);
            }
            assert!(mesh.machines.iter().all(|m| m.notices.is_empty()));
            mesh.blocked.remove(0);
            mesh.heal();
            assert_eq!(
                mesh.machines[0].notices,
                [
                    (earlier, Some(Departure::Kicked)),
                    (later, Some(Departure::Kicked))
                ]
            );
        }
    }
}

#[test]
fn competing_requests_for_one_guest_use_one_decision_slot() {
    for prediction in [0, 8] {
        for (first, in_flight) in [
            (Departure::Left, false),
            (Departure::Kicked, false),
            (Departure::Kicked, true),
        ] {
            let mut mesh = Mesh::new(prediction);

            // Guest zero's request can arrive before the kick, while the
            // kick is pending, or after it has taken the first input slot.
            mesh.machines[3].session.leave();
            if first == Departure::Kicked {
                mesh.machines[0].session.kick(D).unwrap();
            }
            if in_flight {
                mesh.step(None, |_, _| false);
            }
            mesh.control(3, 0);
            assert_eq!(
                mesh.machines[0].session.kick(D),
                Err(KickError::NotActiveGuest(D))
            );
            mesh.machines[0].session.kick(C).unwrap();
            mesh.ends[3] = 2;
            mesh.ends[2] = 3;
            mesh.heal();

            assert_eq!(mesh.machines[3].notices, [(D, Some(first))]);
            for survivor in &mesh.machines[..2] {
                assert_eq!(
                    survivor.notices,
                    [(D, Some(first)), (C, Some(Departure::Kicked))]
                );
                assert!(survivor.shots.contains(&(C, 2)));
                assert!(!survivor.shots.contains(&(C, 3)));
            }
        }
    }
}

#[test]
fn a_delayed_decision_keeps_movement_but_never_repeats_a_shot() {
    for prediction in [0, 8] {
        let mut mesh = Mesh::new(prediction);
        mesh.step(None, |_, _| true);
        mesh.machines[0].session.kick(D).unwrap();
        mesh.ends[3] = 3;
        mesh.increase_delay(A, 3);

        // The decision belongs to the first padding tick, not sample 1's
        // new position at tick 4. B must catch up from retransmissions.
        mesh.blocked.push((A, B));
        for _ in 0..6 {
            mesh.step(None, |_, _| true);
        }
        assert!(mesh.machines[1].committed <= 1);
        assert!(mesh.machines[0].notices.is_empty());
        mesh.blocked.clear();
        mesh.heal();
        for survivor in &mesh.machines[..3] {
            assert!(survivor.shots.contains(&(D, 2)));
            assert!(!survivor.shots.contains(&(D, 3)));
            assert!(survivor.shots.contains(&(A, 1)));
        }
    }
}

#[test]
fn buffered_departing_controls_do_not_consume_another_sample() {
    for prediction in [0, 8] {
        let mut mesh = Mesh::new(prediction);
        mesh.increase_delay(D, 6);
        mesh.machines[0].session.kick(D).unwrap();
        mesh.ends[3] = 2;
        for _ in 0..10 {
            mesh.step(None, |_, _| false);
        }
        assert_eq!(mesh.machines[3].samples, 1);
        assert!(mesh.machines[3].committed > 2);
        mesh.heal();
        assert_eq!(mesh.machines[3].samples, 1);
    }
}

#[test]
fn release_needs_the_targets_vote_even_when_its_inputs_are_available() {
    for prediction in [0, 8] {
        let mut mesh = Mesh::new(prediction);
        // D can supply both inputs in lockstep without hearing from A.
        mesh.increase_delay(D, 1);
        mesh.machines[0].session.kick(D).unwrap();
        mesh.ends[3] = 2;
        mesh.blocked.push((A, D));
        for _ in 0..8 {
            mesh.step(None, |_, _| true);
        }
        assert!(mesh.machines[..3].iter().all(|m| m.committed > 2));
        assert!(mesh.machines.iter().all(|m| m.notices.is_empty()));
        mesh.blocked.clear();
        mesh.heal();
        assert_eq!(mesh.machines[3].notices, [(D, Some(Departure::Kicked))]);
    }
}

#[test]
fn a_final_vote_during_recovery_waits_for_the_commit() {
    for prediction in [0, 8] {
        let mut mesh = Mesh::new(prediction);
        mesh.machines[0].session.kick(D).unwrap();
        mesh.ends[3] = 2;
        for _ in 0..10 {
            mesh.step(None, |i, _| i != 1);
        }
        let vote = mesh.machines[1].session.pop_reliable(A).unwrap();
        mesh.lose(&[2]);
        assert!(mesh.ends[2] > 2);
        mesh.machines[0].session.receive_reliable(B, &vote);
        mesh.notices();
        assert!(mesh.machines[0].notices.is_empty());
        assert!(mesh.machines[0].session.pop_reliable(D).is_none());

        mesh.heal();
        for i in [0, 1, 3] {
            assert_eq!(
                mesh.machines[i].notices,
                [(C, None), (D, Some(Departure::Kicked))]
            );
        }
    }
}

#[test]
fn release_keeps_earlier_comparisons_and_later_authority_reports() {
    for prediction in [0, 8] {
        let mut mesh = Mesh::with_options(Options {
            max_prediction: prediction,
            checksum_interval: NonZeroU32::new(5),
            ..Options::default()
        });
        // B's snapshot 5 disagrees with everyone else. Hold its outgoing
        // reports until the authority has released D.
        for _ in 0..14 {
            mesh.step(None, |i, _| i != 1);
        }
        assert!(mesh.machines.iter().all(|m| m.committed > 5));
        mesh.ends[3] = mesh.machines[0].samples + 2;
        mesh.machines[0].session.kick(D).unwrap();
        for _ in 0..10 {
            mesh.step(None, |i, _| i != 1);
        }
        // The readiness vote must precede B's older unsent diagnostics.
        let vote = mesh.machines[1].session.pop_reliable(A).unwrap();
        mesh.machines[0].session.receive_reliable(B, &vote);
        mesh.notices();
        assert_eq!(mesh.machines[0].notices, [(D, Some(Departure::Kicked))]);
        assert!(mesh.disagreements.is_empty());

        mesh.heal();
        mesh.disagreements.sort();
        assert_eq!(
            mesh.disagreements,
            [(5, B, D), (5, B, C), (5, B, A), (30, A, B), (30, A, C)]
        );
    }
}

#[test]
fn a_pending_decision_cannot_skip_the_next_authority_shot() {
    for prediction in [0, 8] {
        let mut mesh = Mesh::new(prediction);
        mesh.increase_delay(A, 3);
        mesh.step(None, |_, _| true);

        // The first shot occupies tick 3. A asks to reduce delay, but every
        // new sample fires another shot. The decision must travel with shot 1.
        mesh.machines[0].session.set_target_input_delay(0).unwrap();
        mesh.machines[0].session.kick(D).unwrap();
        mesh.ends[3] = 6;
        mesh.heal();
        for survivor in &mesh.machines[..3] {
            assert!(survivor.shots.contains(&(A, 1)));
            assert!(survivor.shots.contains(&(D, 5)));
            assert!(!survivor.shots.contains(&(D, 6)));
        }
    }
}

#[test]
fn the_first_available_slot_survives_a_loss_before_assignment() {
    for prediction in [0, 8] {
        for reason in [Departure::Kicked, Departure::Left] {
            let mut mesh = Mesh::new(prediction);
            if reason == Departure::Kicked {
                mesh.kick_pair(D, C);
            }
            mesh.lose(&[3]);
            assert!(mesh.machines[0].session.recovering());
            if reason == Departure::Left {
                mesh.machines[2].session.leave();
                mesh.control(2, 0);
            }

            // C takes slot zero whether it was queued behind D's cancelled
            // request or asked to leave while D's recovery was in progress.
            mesh.ends[2] = 2;
            mesh.heal();
            for survivor in &mesh.machines[..2] {
                assert_eq!(survivor.notices, [(D, None), (C, Some(reason))]);
                assert!(survivor.shots.contains(&(C, 1)));
                assert!(!survivor.shots.contains(&(C, 2)));
            }
        }
    }
}

#[test]
fn one_retirement_notice_covers_both_delayed_releases() {
    for prediction in [0, 8] {
        let mut mesh = Mesh::new(prediction);
        mesh.kick_pair(C, D);
        // Both releases precede the next UDP probe. B sees only the later
        // retirement boundary while its reliable connection is backed up.
        for _ in 0..420 {
            mesh.step(None, |i, j| (i, j) != (0, 1));
        }
        assert!(mesh.machines[2].closed && mesh.machines[3].closed);
        assert!(mesh.machines[1].notices.is_empty());
        assert!(mesh.machines[1].committed > 190);
        for id in [C, D] {
            assert!(mesh.machines[1].session.network_stats(id).is_none());
        }
        mesh.heal();
        assert_eq!(
            mesh.machines[1].notices,
            [(C, Some(Departure::Kicked)), (D, Some(Departure::Kicked))]
        );
    }
}

#[test]
fn recovery_reaches_the_departing_guest_before_its_own_kick() {
    for prediction in [0, 8] {
        let mut mesh = Mesh::new(prediction);
        mesh.increase_delay(D, 1);
        mesh.machines[0].session.kick(D).unwrap();
        mesh.ends[3] = 2;
        mesh.blocked.push((A, D));

        // D supplied both required inputs but never heard about the kick.
        // Let A and B confirm beyond even D's last speculative sample.
        for _ in 0..18 {
            mesh.step(None, |_, _| true);
        }
        assert_eq!(mesh.machines[3].committed, 0);
        let assigned = mesh.machines[3].samples + 1;
        assert!(mesh.machines[..2].iter().all(|m| m.committed > assigned));

        // Only the reliable commitment tells D why C's cutoff is valid.
        mesh.lose(&[2]);
        assert!(mesh.ends[2] > assigned);
        for _ in 0..4 {
            mesh.step(None, |_, _| true);
        }
        assert!(!mesh.machines[3].session.recovering());
        assert_eq!(mesh.machines[3].notices, [(C, None)]);

        mesh.blocked.clear();
        mesh.heal();
        assert_eq!(
            mesh.machines[0].notices,
            [(C, None), (D, Some(Departure::Kicked))]
        );
    }
}

#[test]
fn the_authority_keeps_playing_after_the_last_guest_leaves() {
    for prediction in [0, 8] {
        let mut mesh = Mesh::new(prediction);
        mesh.lose(&[2, 3]);
        mesh.machines[1].session.leave();
        mesh.control(1, 0);
        mesh.ends[1] = 2;
        mesh.heal();

        let host = &mesh.machines[0];
        assert_eq!(host.notices.last(), Some(&(B, Some(Departure::Left))));
        assert!(host.shots.contains(&(B, 1)));
        assert!(!host.shots.contains(&(B, 2)));
        assert!(host.shots.contains(&(A, 95)));
        assert!(host.session.next_timeout().is_none());
    }
}
