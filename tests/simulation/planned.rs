//! Four machines with distinct, numbered commands. A reliable link can be
//! blocked for several resend windows without blocking gameplay on the mesh.

use super::{
    link::{Message, Prefix},
    model::Controls,
    scenario::choice,
};
use ggrsx::{
    ClientId, ClientInput, Departure, Event, KickError, MembershipChange, Options, Session,
    SyncTest, Tick, TickInputs,
};
use hegel::{TestCase, generators as gs};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    num::{NonZeroU16, NonZeroU32},
    time::Duration,
};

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

// The checksum covers the whole path to this snapshot, including absent
// participants, command identities and the order of simultaneous removals.
fn checksum(mut state: u128, tick: &TickInputs<Controls>) -> u128 {
    let mut add = |word: u64| {
        state = state
            .wrapping_mul(0x100000001b3)
            .wrapping_add(u128::from(word));
    };
    add(tick.membership_changes.len() as u64);
    for MembershipChange::Left(id) in &tick.membership_changes {
        add(id.0);
    }
    add(tick.clients.len() as u64);
    for entry in &tick.clients {
        add(entry.client.0);
        add(entry.input.number.into());
        add(entry.input.held.into());
        add(entry.input.shot.map_or(0, |n| u64::from(n) + 1));
    }
    state
}

// The test evaluates the issued batch immediately but keeps its results
// private until the worker finishes. No advance may run in the meantime.
struct Worker {
    due: u64,
    results: Vec<(Tick, u128)>,
}

struct Machine {
    session: Session<Controls>,
    game: Vec<TickInputs<Controls>>,
    checksums: Vec<u128>,
    worker: Option<Worker>,
    received: [Prefix; 4],
    // Only decisions delivered to this machine affect its predictions.
    stops: [u32; 4],
    frozen: [bool; 4],
    // A vote already queued before Prepare may still arrive afterwards.
    cancelled_before_ready: [bool; 4],
    settled: u32,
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
            checksums: vec![0],
            worker: None,
            received: Default::default(),
            stops: [u32::MAX; 4],
            frozen: [false; 4],
            cancelled_before_ready: [false; 4],
            settled: 0,
            committed: 0,
            samples: 0,
            shots: BTreeSet::new(),
            closed: false,
            notices: vec![],
        }
    }

    fn known(&self) -> u32 {
        self.received
            .iter()
            .zip(self.stops)
            .filter_map(|(r, end)| (r.end < end).then_some(r.end))
            .min()
            .unwrap()
    }

    fn frame(&self, n: u32, delays: &[Delay; 4]) -> TickInputs<Controls> {
        let mut clients = vec![];
        let mut membership_changes = vec![];
        for client in [D, B, C, A] {
            let i = index(client);
            if self.stops[i] == n {
                membership_changes.push(MembershipChange::Left(client));
            }
            if self.stops[i] <= n {
                continue;
            }
            let end = self.received[i].end;
            let input = if n < end {
                delays[i].expected(client, n)
            } else {
                Controls {
                    held: end > 0 && delays[i].expected(client, end - 1).held,
                    ..Controls::default()
                }
            };
            clients.push(ClientInput { client, input });
        }
        TickInputs {
            clients,
            membership_changes,
        }
    }

    fn finish(&mut self, now: u64) {
        if self.worker.as_ref().is_some_and(|w| w.due > now) {
            return;
        }

        if let Some(work) = self.worker.take() {
            for (tick, value) in work.results {
                self.session.submit_checksum(tick, value);
            }
        }

        let until = self.session.confirmed_until().0;
        assert!((self.committed..=self.settled).contains(&until));
        for n in self.committed..until {
            for entry in &self.game[n as usize].clients {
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

    fn advance(
        &mut self,
        id: ClientId,
        delays: &[Delay; 4],
        schedule: &mut Schedule,
        due: u64,
        inject: Option<Injection>,
    ) {
        let i = index(id);
        let tip = self.game.len() as u32;
        assert_eq!(self.session.next_tick().0, tip);
        assert_eq!(self.session.inputs_known_until().0, self.known());
        assert_eq!(self.session.recovering(), self.frozen.contains(&true));
        if self.session.recovering() {
            assert!(
                self.session
                    .advance_tick(|| panic!("sampled during recovery"))
                    .unwrap()
                    .is_none()
            );
            assert_eq!(self.session.next_tick().0, tip);
            assert_eq!(self.session.confirmed_until().0, self.committed);
            return;
        }

        let before = self.received[i].end;
        let batch = self
            .session
            .advance_tick(|| {
                assert!(before < self.stops[i], "sampled after final assignment");
                assert_eq!(self.samples, tip, "sampled twice or skipped an active tick");
                self.samples += 1;
                self.received[i].end = self.samples + delays[i].amount;
                command(id, tip)
            })
            .unwrap();

        if id == A {
            for n in before..self.received[i].end {
                if let Some(target) = schedule.pending.pop_front() {
                    self.stops[target] = n + 2;
                    schedule.ends[target] = n + 2;
                    schedule.decisions.insert(n, target);
                }
            }
        }

        // Compare every replayable actual frame before replacing anything.
        // A newly available input can disprove an old prediction; newer
        // guesses alone cannot require rollback.
        let options = self.session.options();
        let distance = match options.sync_test {
            SyncTest::Disabled => 0,
            SyncTest::Replay { distance, .. } => u32::from(distance.get()),
        };
        let correction = (self.committed..tip)
            .find(|&n| {
                self.game[n as usize].clients.iter().any(|v| {
                    let source = index(v.client);
                    n >= self.stops[source]
                        || (n < self.received[source].end
                            && v.input != delays[source].expected(v.client, n))
                })
            })
            .unwrap_or(tip);
        assert!(correction >= self.settled);

        let available = self.known();
        assert_eq!(self.session.inputs_known_until().0, available);
        let ready = self.samples > tip || self.received[i].end >= self.stops[i];
        let end = tip + u32::from(ready && tip < available + options.max_prediction);
        assert_eq!(self.session.next_tick().0, end);
        let actual = end.min(available);
        assert!(actual >= self.settled);
        assert_eq!(
            self.session.confirmed_until().0,
            actual.min(end.saturating_sub(distance))
        );
        assert_eq!(batch.is_some(), end > correction);

        if let Some(batch) = batch {
            let start = batch.start.0;
            assert_eq!(start, correction.min(tip.saturating_sub(distance)));
            assert!(start >= self.committed && tip - start <= options.max_prediction.max(distance));
            assert_eq!(batch.steps.len(), (end - start) as usize);
            let mut results = vec![];
            for (n, step) in (start..end).zip(batch.steps) {
                assert_eq!(step.snapshot_tick, Tick(n + 1));
                if n < correction {
                    assert_eq!(step.inputs, self.game[n as usize]);
                } else {
                    assert_eq!(step.inputs, self.frame(n, delays), "{id:?} issued tick {n}");
                }

                let value = checksum(self.checksums[n as usize], &step.inputs);
                if n < tip {
                    self.game[n as usize] = step.inputs;
                    self.checksums[n as usize + 1] = value;
                } else {
                    self.game.push(step.inputs);
                    self.checksums.push(value);
                }

                assert_eq!(
                    step.needs_checksum,
                    options.sync_test.verifies()
                        || options
                            .checksum_interval
                            .is_some_and(|interval| (n + 1).is_multiple_of(interval.get()))
                );
                if step.needs_checksum {
                    results.push((
                        step.snapshot_tick,
                        inject.map_or(value, |f| f(id, n + 1, tip, value)),
                    ));
                }
            }
            self.worker = Some(Worker { due, results });
        }

        assert_eq!(self.game.len(), end as usize);
        for n in self.committed..actual {
            assert_eq!(self.game[n as usize], self.frame(n, delays));
            for j in 0..4 {
                assert_eq!(
                    self.stops[j].cmp(&n),
                    schedule.ends[j].cmp(&n),
                    "wrong settled membership at {n}"
                );
            }
        }
        self.settled = actual;
    }
}

type Disagreement = (u32, (ClientId, u128), (ClientId, u128), u32);

type Injection = fn(ClientId, u32, u32, u128) -> u128;

struct Schedule {
    pending: VecDeque<usize>,
    decisions: BTreeMap<u32, usize>,
    ends: [u32; 4],
}

impl Schedule {
    fn request(&mut self, i: usize) {
        if self.ends[i] == u32::MAX && !self.pending.contains(&i) {
            self.pending.push_back(i);
        }
    }
}

struct Mesh {
    machines: [Machine; 4],
    schedule: Schedule,
    frame: u64,
    delays: [Delay; 4],
    inject: Option<Injection>,
    disagreements: Vec<Disagreement>,
    blocked: Vec<(ClientId, ClientId)>,
    round: u64,
    // The authority acknowledges its worker locally. Guests report by FIFO.
    ready: [bool; 4],
    sequences: [[u64; 4]; 4],
    arrivals: BTreeMap<u64, Vec<(usize, usize, Vec<u8>)>>,
    stop: Option<u32>,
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
            schedule: Schedule {
                pending: VecDeque::new(),
                decisions: BTreeMap::new(),
                ends: [u32::MAX; 4],
            },
            frame: 0,
            delays: [Delay::default(); 4],
            inject: None,
            disagreements: vec![],
            blocked: vec![],
            round: 0,
            ready: [false; 4],
            sequences: Default::default(),
            arrivals: BTreeMap::new(),
            stop: None,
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

    fn kick(&mut self, id: ClientId) {
        self.machines[0].session.kick(id).unwrap();
        self.schedule.request(index(id));
    }

    fn kick_pair(&mut self, earlier: ClientId, later: ClientId) {
        self.kick(earlier);
        self.kick(later);
    }

    fn receive_control(&mut self, source: usize, dest: usize, bytes: &[u8]) {
        assert!(!self.machines[source].closed && !self.machines[dest].closed);
        // Read only the routing fields on real control frames. Prepare
        // freezes the old stream; each Data supplies one consecutive input.
        let (kind, body) = postcard::take_from_bytes::<u32>(bytes).unwrap();
        match kind {
            0 => {
                let (_, lost, _) = postcard::from_bytes::<(u64, u64, Option<u32>)>(body).unwrap();
                let j = index(ClientId(lost));
                let guest = &mut self.machines[dest];
                guest.cancelled_before_ready[j] = guest.received[j].end < guest.stops[j];
                guest.frozen[j] = true;
                self.update_cutoffs();
            }
            2 => {
                let (round, confirmed) = postcard::from_bytes::<(u64, u32)>(body).unwrap();
                if round == self.round {
                    assert_eq!(confirmed, self.machines[source].settled);
                    self.ready[source] = true;
                }
            }
            4 => {
                let ((round, lost, tick), _) =
                    postcard::take_from_bytes::<(u64, u64, u32)>(body).unwrap();
                let j = index(ClientId(lost));
                if dest != 0 || round == self.round {
                    assert!(self.machines[dest].frozen[j]);
                    assert!(self.machines[source].received[j].end > tick);
                    assert_eq!(self.machines[dest].received[j].end, tick);
                    self.machines[dest].received[j].end += 1;
                }
            }
            7 => self.schedule.request(source),
            8 => {
                let target = postcard::from_bytes::<u64>(body).unwrap();
                assert!(
                    !self.machines[source].cancelled_before_ready[index(ClientId(target))],
                    "stale vote from {:?} for {target}",
                    IDS[source]
                );
            }
            _ => {}
        }
        self.machines[dest]
            .session
            .receive_reliable(IDS[source], bytes);
    }

    fn control(&mut self, source: usize, dest: usize) {
        while let Some(bytes) = self.machines[source].session.pop_reliable(IDS[dest]) {
            self.receive_control(source, dest, &bytes);
        }
    }

    // A guest awaiting its own Release still runs, but A no longer asks
    // it for a recovery report or includes it in the frozen maximum.
    fn recovery_member(&self, i: usize) -> bool {
        !self.machines[i].closed
            && !self.machines[0]
                .notices
                .iter()
                .any(|(id, reason)| *id == IDS[i] && reason.is_some())
    }

    fn notices(&mut self) {
        // At the end of a step we have serviced both directions. A decision
        // is irrevocable as soon as A has all reports and every required
        // record, even if no guest has received the decision yet.
        let losses = self.machines[0].frozen;
        let commit = (0..4).all(|i| {
            (!self.recovery_member(i) || self.ready[i])
                && (!losses[i] || self.machines[0].received[i].end >= self.schedule.ends[i])
        });

        for (i, machine) in self.machines.iter_mut().enumerate() {
            while let Some(event) = machine.session.pop_event().unwrap() {
                match event {
                    Event::Released { client, reason } => {
                        machine.notices.push((client, Some(reason)));
                        if client == IDS[i] {
                            machine.closed = true;
                            machine.session.connection_lost(A);
                        }
                    }
                    Event::Disconnected(client) => {
                        let j = index(client);
                        assert!(machine.frozen[j]);
                        machine.frozen[j] = false;
                        machine.stops[j] = self.schedule.ends[j];
                        assert!(machine.received[j].end >= machine.stops[j]);
                        machine.notices.push((client, None));
                    }
                    Event::Desync {
                        tick,
                        first,
                        second,
                    } if self.inject.is_some() => {
                        assert_eq!(IDS[i], A);
                        self.disagreements.push((
                            tick.0,
                            first,
                            second,
                            machine.session.next_tick().0,
                        ));
                    }
                    other => panic!("unexpected notice {other:?}"),
                }
            }
        }
        assert_eq!(
            self.machines[0].frozen,
            if commit { [false; 4] } else { losses }
        );

        // Commit and the next Prepare can drain together. Only now have
        // the guests cleared the previous losses from their frozen sets.
        if self.machines[0].frozen.contains(&true) {
            self.update_cutoffs();
        }
    }

    fn deliver(&mut self, i: usize, j: usize, bytes: &[u8]) {
        if self.machines[j].closed {
            return;
        }

        let assigned = self.machines[i].received[i].end;
        let receiver = &mut self.machines[j];
        let tip = receiver.game.len() as u32;
        let (kind, body) = postcard::take_from_bytes::<u32>(bytes).unwrap();
        if !receiver.frozen[i] && !receiver.notices.iter().any(|(id, _)| *id == IDS[i]) {
            // A Decision carries one input. Unlike an ordinary delta it
            // can't be buffered across a gap in the authority stream.
            if kind == 4 {
                let ((start, _, id, _), _) =
                    postcard::take_from_bytes::<(u32, u32, u64, u32)>(body).unwrap();
                let target = index(ClientId(id));
                assert_eq!(i, 0);
                assert!(start < assigned);
                assert_eq!(self.schedule.decisions[&start], target);
                if start == receiver.received[i].end && start < tip + 128 {
                    receiver.received[i].deliver(tip, start, start + 1);
                    // Prepare cancels only its target. Keep an already known
                    // stop, but never learn a new one for a frozen stream.
                    if !receiver.frozen[target] {
                        receiver.stops[target] = receiver.stops[target].min(start + 2);
                    }
                }
            } else if kind == 0
                && let Message::Inputs { start, end, .. } = Message::read(bytes)
            {
                assert!(end <= assigned);
                if i == 0 {
                    assert!(self.schedule.decisions.range(start..end).next().is_none());
                }
                receiver.received[i].deliver(tip, start, end);
            }
        }
        receiver
            .session
            .receive_datagram(Duration::from_millis(self.frame * 16), IDS[i], bytes);
    }

    fn step(&mut self, faults: Option<u64>, reliable: impl Fn(usize, usize) -> bool) {
        self.frame += 1;
        let now = Duration::from_millis(self.frame * 16);
        for (i, machine) in self.machines.iter_mut().enumerate() {
            if machine.closed {
                continue;
            }
            machine.session.handle_timeout(now);
            for j in 0..4 {
                if !machine.frozen[j] {
                    machine.received[j].resume();
                }
            }

            machine.finish(self.frame);
            if machine.worker.is_none() && self.stop.is_none_or(|n| machine.game.len() < n as usize)
            {
                if i == 0 && machine.frozen.contains(&true) {
                    self.ready[0] = true;
                }
                let latency =
                    faults.map_or(0, |seed| choice(seed ^ (0x100 + i as u64), self.frame) % 4);
                machine.advance(
                    IDS[i],
                    &self.delays,
                    &mut self.schedule,
                    self.frame + latency,
                    self.inject,
                );
                machine.finish(self.frame);
            }

            while let Some(packet) = machine.session.pop_datagram() {
                let j = index(packet.destination);
                if self.blocked.contains(&(IDS[i], IDS[j])) {
                    continue;
                }
                self.sequences[i][j] += 1;
                let roll = faults
                    .map(|seed| choice(choice(seed, (4 * i + j) as u64), self.sequences[i][j]));
                if roll.is_some_and(|n| n % 10 < 3) {
                    continue;
                }
                let delay = roll.map_or(0, |n| (n >> 8) % 5);
                let due = self.frame + delay;
                if roll.is_some_and(|n| n % 10 == 9) {
                    self.arrivals
                        .entry(due + 1)
                        .or_default()
                        .push((i, j, packet.bytes.clone()));
                }
                self.arrivals
                    .entry(due)
                    .or_default()
                    .push((i, j, packet.bytes));
            }
        }

        let mut packets = self.arrivals.remove(&self.frame).unwrap_or_default();
        if faults.is_some_and(|seed| choice(seed ^ 0x200, self.frame) & 1 != 0) {
            packets.reverse();
        }
        for (i, j, bytes) in packets {
            self.deliver(i, j, &bytes);
        }
        for i in 1..4 {
            if self.machines[i].closed {
                continue;
            }
            for (sender, recipient) in [(i, 0), (0, i)] {
                if !reliable(sender, recipient) {
                    continue;
                }
                if faults.is_none() {
                    self.control(sender, recipient);
                } else if let Some(bytes) =
                    self.machines[sender].session.pop_reliable(IDS[recipient])
                {
                    self.receive_control(sender, recipient, &bytes);
                }
            }
        }
        self.notices();
    }

    // Losing the only witness to a longer prefix can lower *all* tentative
    // cutoffs. A committed loss is no longer frozen at A, even while guests
    // await installation. Use original assignments, never provisional ends.
    fn update_cutoffs(&mut self) {
        let losses = self.machines[0].frozen;
        let mut frozen = 0;
        for (i, machine) in self.machines.iter().enumerate() {
            if !self.recovery_member(i) {
                continue;
            }
            if machine.frozen != losses {
                return;
            }
            frozen = frozen.max(machine.settled);
        }

        for (i, lost) in losses.into_iter().enumerate() {
            if lost {
                let plan = self
                    .schedule
                    .decisions
                    .iter()
                    .find(|&(_, &target)| target == i);
                self.schedule.ends[i] = plan.map_or(frozen, |(slot, _)| frozen.min(slot + 2));
            }
        }
    }

    fn disconnect(&mut self, i: usize) {
        assert!(!self.machines[i].closed);
        let lost_member = self.recovery_member(i);
        self.machines[i].closed = true;
        self.machines[0].session.connection_lost(IDS[i]);
        if !lost_member {
            return;
        }

        self.schedule.pending.retain(|&id| id != i);
        self.round += 1;
        self.ready = [false; 4];
        self.machines[0].frozen[i] = true;
        self.update_cutoffs();
    }

    fn lose(&mut self, lost: &[usize]) {
        for &i in lost {
            self.disconnect(i);
        }
        for i in 1..4 {
            if !self.machines[i].closed {
                self.control(0, i);
            }
        }
        self.notices();
    }

    fn heal(&mut self) {
        let goal = self
            .machines
            .iter()
            .map(|m| m.game.len() as u32)
            .max()
            .unwrap()
            + 96;
        let replay = match self.machines[0].session.options().sync_test {
            SyncTest::Disabled => 0,
            SyncTest::Replay { distance, .. } => u32::from(distance.get()),
        };
        // Let every machine catch up and drain, then request one more
        // batch to repair the last predictions made by the fastest game.
        let stop = goal + replay;
        self.stop = Some(stop);
        for _ in 0..500 {
            self.step(None, |_, _| true);
            if self
                .machines
                .iter()
                .all(|m| m.closed || (m.game.len() == stop as usize && m.worker.is_none()))
            {
                break;
            }
        }
        for _ in 0..16 {
            self.step(None, |_, _| true);
        }

        self.stop = Some(stop + 1);
        for _ in 0..16 {
            self.step(None, |_, _| true);
        }

        assert!(self.schedule.pending.is_empty());
        for (i, machine) in self.machines.iter().enumerate() {
            assert_eq!(machine.closed, self.schedule.ends[i] != u32::MAX);
            if machine.closed {
                continue;
            }
            assert_eq!(machine.game.len(), (stop + 1) as usize);
            assert!(machine.worker.is_none() && machine.committed >= goal);
            for (j, other) in self.machines.iter().enumerate() {
                if i != j && !other.closed {
                    assert_eq!(
                        machine
                            .session
                            .network_stats(IDS[j])
                            .unwrap()
                            .unacked_inputs,
                        0
                    );
                    assert_eq!(other.received[i].end, machine.received[i].end);
                }
            }
        }
    }
}

#[test]
fn delayed_release_and_another_loss_do_not_reinstate_ack_obligations() {
    let mut mesh = Mesh::new(8);
    mesh.kick(D);

    // B has the decision. Block A's datagrams before D supplies its final input
    // and through the first 250 ms probe, so even an immediate notice is lost.
    mesh.step(None, |i, j| (i, j) != (0, 1));
    assert!(!mesh.machines[3].closed);
    mesh.blocked.push((A, B));
    for _ in 0..19 {
        mesh.step(None, |i, j| (i, j) != (0, 1));
    }
    assert!(mesh.machines[3].closed);
    mesh.blocked.clear();
    assert!(mesh.machines[1].session.network_stats(D).is_some());

    // A later probe must retire the route before B needs more ACKs from D.
    for _ in 0..128 {
        mesh.step(None, |i, j| (i, j) != (0, 1));
    }
    assert!(mesh.machines[1].session.network_stats(D).is_none());
    for _ in 128..480 {
        mesh.step(None, |i, j| (i, j) != (0, 1));
    }
    assert!(mesh.machines[1].notices.is_empty());
    assert!(mesh.machines[1].committed > 460);

    mesh.lose(&[2]);
    mesh.heal();
    for machine in &mesh.machines[..2] {
        assert_eq!(machine.notices, [(D, Some(Departure::Kicked)), (C, None)]);
    }
}

#[test]
fn recovery_does_not_wait_for_a_guest_to_receive_its_release() {
    let mut mesh = Mesh::new(8);
    mesh.kick(D);
    for _ in 0..5 {
        mesh.step(None, |i, j| (i, j) != (0, 3));
    }
    assert_eq!(mesh.machines[0].notices, [(D, Some(Departure::Kicked))]);

    mesh.disconnect(2);
    for _ in 0..6 {
        mesh.step(None, |i, j| (i, j) != (0, 3));
    }
    assert!(!mesh.machines[3].closed);
    for machine in &mesh.machines[..2] {
        assert_eq!(machine.notices, [(D, Some(Departure::Kicked)), (C, None)]);
    }
    mesh.heal();
}

#[test]
fn eof_before_a_guest_receives_its_release_does_not_start_recovery() {
    let mut mesh = Mesh::new(8);
    mesh.kick(D);
    for _ in 0..5 {
        mesh.step(None, |i, j| (i, j) != (0, 3));
    }
    assert_eq!(mesh.machines[0].notices, [(D, Some(Departure::Kicked))]);
    assert!(!mesh.machines[3].closed);

    mesh.disconnect(3);
    assert!(!mesh.machines[0].session.recovering());
    mesh.step(None, |_, _| true);

    mesh.disconnect(2);
    assert!(mesh.machines[0].session.recovering());
    assert_eq!(mesh.round, 1);
    mesh.heal();
    for machine in &mesh.machines[..2] {
        assert_eq!(machine.notices, [(D, Some(Departure::Kicked)), (C, None)]);
    }
}

#[test]
fn an_unreleased_guest_can_freeze_far_beyond_its_last_input() {
    let mut mesh = Mesh::new(0);
    mesh.kick(D);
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
    mesh.kick(D);
    for _ in 0..35 {
        mesh.step(None, |_, _| false);
    }
    assert!(mesh.machines.iter().all(|m| m.committed > 30));
    assert_eq!(mesh.machines[3].samples, 2);
    mesh.lose(&[2, 3]);
    assert!(mesh.schedule.ends[2] > 30);
    assert_eq!(mesh.schedule.ends[3], 2);
    mesh.heal();
}

#[test]
fn recovery_keeps_the_last_shot_while_replay_holds_back_effects() {
    let mut mesh = Mesh::with_options(Options {
        max_prediction: 8,
        sync_test: SyncTest::Replay {
            distance: NonZeroU16::new(4).unwrap(),
            verify: false,
        },
        ..Options::default()
    });
    mesh.kick(C);

    // Everyone simulates both of C's shots before any vote reaches A.
    for _ in 0..3 {
        mesh.step(None, |_, _| false);
    }
    for machine in &mesh.machines {
        assert!(machine.settled >= 2);
        assert_eq!(machine.committed, 0);
    }

    mesh.lose(&[2]);
    assert_eq!(mesh.schedule.ends[2], 2);
    mesh.heal();
    assert!(mesh.machines[0].shots.contains(&(C, 1)));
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

    let sync_test = match NonZeroU16::new(tc.draw(gs::integers::<u16>().max_value(16))) {
        Some(distance) => SyncTest::Replay {
            distance,
            verify: tc.draw(gs::booleans()),
        },
        None => SyncTest::Disabled,
    };
    tc.event(match sync_test {
        SyncTest::Disabled => "configured replay disabled",
        SyncTest::Replay { verify: true, .. } => "configured verified replay",
        SyncTest::Replay { verify: false, .. } => "configured unverified replay",
    });

    let mut mesh = Mesh::with_options(Options {
        max_prediction: prediction,
        target_bytes: 64,
        sync_test,
        ..Options::default()
    });

    let delay = tc.draw(gs::integers::<u32>().max_value(16));
    mesh.increase_delay(A, delay);
    mesh.increase_delay(early, tc.draw(gs::integers::<u32>().max_value(8)));
    for _ in 0..warmup {
        mesh.step(None, |_, _| true);
    }

    // Even on a stalled retry, decisions begin at the first unassigned input.
    let samples = mesh.machines[0].samples;
    let first = mesh.machines[0].received[0].end;
    mesh.machines[index(early)].session.leave();
    mesh.control(index(early), 0);
    mesh.kick(late);
    for _ in 0..before_loss {
        mesh.step(Some(seed), |_, _| false);
    }

    // A lost request vacates its slot only if no new sample has assigned
    // that tick. Every sample in this script contains a non-skippable shot.
    if failure & 1 != 0 && mesh.machines[0].samples == samples {
        tc.event("first request cancelled before assignment");
    }

    match failure {
        1 => mesh.lose(&[index(early)]),
        2 => mesh.lose(&[index(late)]),
        3 => mesh.lose(&[index(late), index(early)]),
        _ => {}
    }
    mesh.heal();
    let decisions = &mesh.schedule.decisions;
    if decisions.len() == 2 {
        assert_eq!(decisions[&first], index(early));
        assert_eq!(decisions[&(first + 1)], index(late));
        tc.event(if early > late {
            "larger client ID assigned first"
        } else {
            "smaller client ID assigned first"
        });
    } else {
        tc.event("fewer than two decisions assigned");
    }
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
    let unknown = ClientId(99);
    assert_eq!(
        mesh.machines[0].session.kick(unknown),
        Err(KickError::NotActiveGuest(unknown))
    );

    mesh.machines[0].session.leave();
    assert_eq!(
        mesh.machines[0].session.kick(D),
        Err(KickError::NotActiveGuest(D))
    );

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
    mesh.kick(D);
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

// Seed 6 in overlapping_departures_under_loss: D's request and C's kick
// share a delayed authority burst. C receives the burst during D's freeze.
#[test]
fn delayed_decisions_during_recovery_seed_six() {
    let mut mesh = Mesh::new(8);
    mesh.increase_delay(A, 5);
    mesh.increase_delay(D, 1);
    mesh.machines[3].session.leave();
    mesh.control(3, 0);
    mesh.kick(C);
    for _ in 0..7 {
        mesh.step(Some(6), |_, _| false);
    }

    assert_eq!(mesh.machines[2].received[0].end, 0);
    mesh.lose(&[3]);
    mesh.step(None, |_, _| true);
    assert!(mesh.machines[2].frozen[3]);
    assert_eq!(mesh.machines[2].received[0].end, 9);
    assert_eq!(mesh.machines[2].stops[2..], [3, u32::MAX]);
    assert_eq!(mesh.machines[2].session.inputs_known_until(), Tick(3));

    mesh.heal();
    assert_eq!(mesh.machines[2].stops[3], 2);
    for machine in &mesh.machines[..2] {
        assert_eq!(machine.notices, [(D, None), (C, Some(Departure::Kicked))]);
    }
}

#[test]
fn a_cancelled_decision_cannot_create_a_new_vote() {
    for known in [false, true] {
        let mut mesh = Mesh::new(8);
        mesh.kick(D);
        // Withhold C so even an incorrect stop for D would not change B's
        // known boundary. Only an extra Ready would expose that mistake.
        mesh.blocked.push((C, B));
        if !known {
            mesh.blocked.push((A, B));
        }
        for _ in 0..5 {
            mesh.step(None, |_, _| false);
        }
        assert_eq!(mesh.machines[1].received[3].end, 2);
        assert_eq!(mesh.machines[1].received[0].end > 0, known);
        mesh.lose(&[3]);
        if known {
            let vote = mesh.machines[1].session.pop_reliable(A).unwrap();
            assert_eq!(postcard::from_bytes::<(u32, u64)>(&vote).unwrap(), (8, D.0));
            mesh.receive_control(1, 0, &vote);
        } else {
            assert!(mesh.machines[1].session.pop_reliable(A).is_none());
        }

        mesh.blocked.retain(|&(from, _)| from == C);
        for _ in 0..9 {
            mesh.step(None, |_, _| false);
        }

        assert!(mesh.machines[1].frozen[3] && mesh.machines[1].received[0].end > 0);
        assert_eq!(mesh.machines[1].stops[3], if known { 2 } else { u32::MAX });
        mesh.step(None, |_, _| true);
        mesh.step(None, |_, _| true);
        mesh.blocked.clear();
        mesh.heal();
        assert_eq!(mesh.machines[1].notices, [(D, None)]);
    }
}

#[test]
fn losing_the_only_donor_changes_only_uncommitted_cutoffs() {
    for (committed, flush) in [(false, true), (true, true), (true, false)] {
        let mut mesh = Mesh::new(8);
        mesh.blocked.extend([(D, A), (D, C)]);
        for _ in 0..4 {
            mesh.step(None, |_, _| true);
        }
        assert_eq!(mesh.machines.each_ref().map(|m| m.settled)[..3], [0, 3, 0]);
        mesh.lose(&[3]);
        assert_eq!(mesh.schedule.ends[3], 3);
        if committed {
            // A fetches D from B. Keep A's repairs and commitment to C
            // queued until the next loss, behind the same blocked writer.
            for _ in 0..3 {
                mesh.step(None, |i, j| (i, j) != (0, 2));
            }
            assert_eq!(mesh.machines[0].notices, [(D, None)]);
            assert!(mesh.machines[2].notices.is_empty());
        }

        if flush {
            mesh.lose(&[1]);
        } else {
            mesh.disconnect(1);
            mesh.step(None, |_, _| true);
        }
        assert_eq!(mesh.schedule.ends[3], if committed { 3 } else { 0 });
        assert_eq!(mesh.schedule.ends[1], 0);
        mesh.blocked.clear();
        mesh.heal();
        for i in [0, 2] {
            assert_eq!(mesh.machines[i].notices, [(D, None), (B, None)]);
        }
    }
}

#[test]
fn recovery_can_overtake_the_decision_and_all_of_the_departing_inputs() {
    let mut mesh = Mesh::new(16);
    mesh.kick(D);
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
            (Departure::Left, true),
            (Departure::Kicked, false),
            (Departure::Kicked, true),
        ] {
            let mut mesh = Mesh::new(prediction);

            mesh.machines[3].session.leave();
            if first == Departure::Kicked {
                mesh.kick(D);
            } else {
                mesh.control(3, 0);
            }

            // Compete while the first request is pending or after it has
            // taken the first input slot. C must still get the second slot.
            if in_flight {
                mesh.step(None, |_, _| false);
            }
            if first == Departure::Kicked {
                mesh.control(3, 0);
            }

            assert_eq!(mesh.machines[0].session.kick(D), Ok(()));
            mesh.kick(C);
            // Repeating D's kick must not move it behind C in the queue.
            assert_eq!(mesh.machines[0].session.kick(D), Ok(()));
            mesh.heal();

            assert_eq!(
                mesh.machines[0].session.kick(D),
                Err(KickError::NotActiveGuest(D))
            );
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
        mesh.kick(D);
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
        mesh.kick(D);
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
        mesh.kick(D);
        mesh.blocked.push((A, D));
        for _ in 0..8 {
            mesh.step(None, |_, _| true);
        }
        assert!(mesh.machines[..3].iter().all(|m| m.committed > 2));
        assert!(mesh.machines.iter().all(|m| m.notices.is_empty()));

        // B and C have already voted. They won't send their votes again.
        assert_eq!(mesh.machines[0].session.kick(D), Ok(()));
        mesh.blocked.clear();
        mesh.heal();
        assert_eq!(mesh.machines[3].notices, [(D, Some(Departure::Kicked))]);
    }
}

#[test]
fn a_final_vote_during_recovery_waits_for_the_commit() {
    for prediction in [0, 8] {
        let mut mesh = Mesh::new(prediction);
        mesh.kick(D);
        for _ in 0..10 {
            mesh.step(None, |i, _| i != 1);
        }
        let vote = mesh.machines[1].session.pop_reliable(A).unwrap();
        mesh.lose(&[2]);
        assert!(mesh.schedule.ends[2] > 2);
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
    // A replay window longer than the 128 retained reports would hide the
    // disagreement if the authority waited for effects to become permanent.
    let replay = SyncTest::Replay {
        distance: NonZeroU16::new(130).unwrap(),
        verify: true,
    };
    for (prediction, sync_test, interval) in [
        (0, SyncTest::Disabled, 5),
        (8, SyncTest::Disabled, 5),
        (8, replay, 1),
    ] {
        let mut mesh = Mesh::with_options(Options {
            max_prediction: prediction,
            sync_test,
            checksum_interval: NonZeroU32::new(interval),
            ..Options::default()
        });

        mesh.inject = Some(|id, tick, tip, value| {
            if matches!((id, tick, tip), (B, 5, _) | (A, 30, _) | (A, 1, 130)) {
                value ^ 1
            } else {
                value
            }
        });

        // B's snapshot 5 disagrees with everyone else. Hold its outgoing
        // reports until the authority has released D.
        for _ in 0..14 {
            mesh.step(None, |i, _| i != 1);
        }
        assert!(mesh.machines.iter().all(|m| m.settled > 5));
        mesh.kick(D);
        for _ in 0..10 {
            mesh.step(None, |i, _| i != 1);
        }

        // The readiness vote must precede B's older unsent diagnostics.
        let vote = mesh.machines[1].session.pop_reliable(A).unwrap();
        mesh.machines[0].session.receive_reliable(B, &vote);
        mesh.notices();
        assert_eq!(mesh.machines[0].notices, [(D, Some(Departure::Kicked))]);
        assert!(mesh.disagreements.is_empty());

        // Replay still needs D's inputs after release. B's report must
        // disagree with A immediately, even while A keeps snapshot zero.
        mesh.step(None, |_, _| true);
        if sync_test == replay {
            assert_eq!(mesh.machines[0].committed, 0);
        }
        assert!(
            mesh.disagreements
                .iter()
                .any(|&(tick, x, y, _)| tick == 5 && x.0 == A && y.0 == B)
        );

        mesh.heal();
        let mut observed = vec![];
        for (tick, x, y, tip) in mesh.disagreements {
            let correct = mesh.machines[0].checksums[tick as usize];
            if x.0 == y.0 {
                assert_eq!((tick, x, y, tip), (1, (A, correct), (A, correct ^ 1), 131));
                observed.push((tick, A, A));
            } else {
                let (wrong, other) = if x.1 == correct { (y, x) } else { (x, y) };
                assert_eq!((wrong.1, other.1), (correct ^ 1, correct));
                observed.push((tick, wrong.0, other.0));
            }
        }
        observed.sort();
        let mut expected = vec![(5, B, D), (5, B, C), (5, B, A), (30, A, B), (30, A, C)];
        if sync_test == replay {
            expected.insert(0, (1, A, A));
        }
        assert_eq!(observed, expected);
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
        mesh.kick(D);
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
        mesh.kick(D);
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
        assert!(mesh.schedule.ends[2] > assigned);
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
        mesh.heal();

        let host = &mesh.machines[0];
        assert_eq!(host.notices.last(), Some(&(B, Some(Departure::Left))));
        assert!(host.shots.contains(&(B, 1)));
        assert!(!host.shots.contains(&(B, 2)));
        assert!(host.shots.contains(&(A, 95)));
        assert!(host.session.next_timeout().is_none());
    }
}

// The leave may still belong to the session, or to a blocked transport.
// Even after a replacement Prepare, it precedes every report on D → A.
#[test]
fn outstanding_leave_survives_replacement_preparation() {
    for handed_off in [false, true] {
        let mut mesh = Mesh::new(8);
        mesh.machines[3].session.leave();
        let held = handed_off.then(|| mesh.machines[3].session.pop_reliable(A).unwrap());
        mesh.lose(&[1, 2]);
        assert!(mesh.machines[3].session.recovering());
        if let Some(bytes) = held {
            mesh.receive_control(3, 0, &bytes);
        }
        mesh.heal();
        assert_eq!(mesh.schedule.decisions.get(&0), Some(&3));
        for i in [0, 3] {
            assert_eq!(
                mesh.machines[i].notices,
                [(B, None), (C, None), (D, Some(Departure::Left))]
            );
        }
        assert!(mesh.machines[0].shots.contains(&(D, 1)));
        assert!(!mesh.machines[0].shots.contains(&(D, 2)));
    }
}

#[hegel::test]
fn a_blocked_leave_and_loss_with_busy_workers(tc: TestCase) {
    let seed = tc.draw(gs::integers::<u64>());
    let mut mesh = Mesh::with_options(Options {
        max_prediction: tc.draw(gs::integers::<u32>().max_value(12)),
        target_bytes: 64,
        sync_test: SyncTest::Replay {
            distance: NonZeroU16::new(tc.draw(gs::integers::<u16>().min_value(1).max_value(12)))
                .unwrap(),
            verify: true,
        },
        ..Options::default()
    });
    mesh.increase_delay(A, tc.draw(gs::integers::<u32>().max_value(16)));
    let before = tc.draw(gs::integers::<u64>().max_value(26));
    let after = tc.draw(gs::integers::<u64>().min_value(4).max_value(48));
    let blocked = tc.draw(gs::integers::<u64>().min_value(1).max_value(after));
    let handed_off = tc.draw(gs::booleans());
    for _ in 0..before {
        mesh.step(Some(seed), |_, _| true);
    }

    mesh.machines[3].session.leave();
    let mut held = handed_off.then(|| mesh.machines[3].session.pop_reliable(A).unwrap());
    if mesh.machines.iter().any(|m| m.worker.is_some()) {
        tc.event("loss with outstanding work");
    }

    mesh.disconnect(2);
    for frame in 0..after {
        if frame == blocked
            && let Some(bytes) = held.take()
        {
            mesh.receive_control(3, 0, &bytes);
        }
        mesh.step(Some(seed), |i, j| {
            if i == 3 && frame < blocked {
                return false;
            }
            let link = choice(seed, 0x300 + (i * 4 + j) as u64);
            frame >= link % 6 && !choice(link, frame).is_multiple_of(3)
        });
        if mesh.machines[3].frozen[2] && frame + 1 == blocked {
            tc.event(if handed_off {
                "Prepare overtook in-flight Leave"
            } else {
                "Prepare overtook queued Leave"
            });
        }
    }

    if let Some(bytes) = held {
        mesh.receive_control(3, 0, &bytes);
    }
    mesh.heal();
    assert_eq!(mesh.schedule.decisions.len(), 1);
    for i in [0, 1, 3] {
        assert_eq!(
            mesh.machines[i].notices,
            [(C, None), (D, Some(Departure::Left))]
        );
    }
}
