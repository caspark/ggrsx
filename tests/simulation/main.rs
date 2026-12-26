//! A deterministic network drives real sessions. A separate game plays the
//! same controls without a network and checks every confirmed tick.

mod client;
mod coverage;
mod departures;
mod edges;
mod link;
mod model;
mod scenario;

use client::Client;
use coverage::Coverage;
use hegel::TestCase;
use link::Network;
use model::Reference;
use scenario::{IDS, LEAVE_AFTER, Scenario, choice};

/// The scheduler jumps to the next arrival, timer or game action. All times
/// here are milliseconds on the simulator's clock, not a client's clock.
struct Run<'a> {
    scenario: &'a Scenario,
    clients: Vec<Client>,
    reference: Reference,
    coverage: Coverage,
    time: u64,
    /// Only the first `active` clients are still playing after a departure.
    active: usize,
}

impl<'a> Run<'a> {
    fn new(scenario: &'a Scenario) -> Self {
        let active = scenario.players.len();
        Self {
            scenario,
            clients: (0..active).map(|id| Client::new(id, scenario)).collect(),
            reference: Reference::new(scenario, 512),
            coverage: Coverage::default(),
            time: 0,
            active,
        }
    }

    fn step(&mut self, network: &mut Network, goal: u32) {
        self.coverage.steps += 1;
        assert!(
            self.coverage.steps < 100_000,
            "the same deadline kept firing"
        );
        let next_wake = self.clients[..self.active]
            .iter()
            .map(|c| c.wake(goal))
            .min()
            .unwrap();
        let arrival = network.arrivals.keys().next().copied().unwrap_or(u64::MAX);
        self.time = self.time.max(next_wake.min(arrival));
        assert!(
            self.time < self.scenario.heal_ms + 30_000,
            "recovery deadline passed"
        );

        // If a worker and a packet are ready together, sometimes finish the
        // old batch first. Otherwise the worker sees an arrival mid-batch.
        let ties = choice(self.scenario.seed, self.time);
        if ties & 2 != 0 {
            for client in &mut self.clients[..self.active] {
                client.finish_if_due(self.time, &self.reference, &mut self.coverage);
            }
        }

        let mut arrivals = network.arrivals.remove(&self.time).unwrap_or_default();
        if ties & 1 != 0 {
            arrivals.reverse();
        }
        for packet in arrivals {
            if packet.dest >= self.active {
                continue;
            }
            network.deliver(&packet, &mut self.coverage);
            let client = &mut self.clients[packet.dest];
            self.coverage.busy_packet += u64::from(client.busy());
            client.receive(self.time, packet.source, &packet.bytes);
        }

        // An arrival at the disconnect deadline wins the tie. Otherwise vary
        // which machine runs first, without relying on thread scheduling.
        for turn in 0..self.active {
            let id = (turn + (ties % self.active as u64) as usize) % self.active;

            // Send receipts before issuing work. That lets the test tell
            // whether the worker started before or after a correction arrived.
            self.clients[id].service_timer(self.time, &mut self.coverage);
            self.drain(id, network);

            self.clients[id].service_game(
                self.time,
                goal,
                self.scenario,
                &self.reference,
                &mut self.coverage,
            );
            self.drain(id, network);
        }
    }

    fn drain(&mut self, id: usize, network: &mut Network) {
        self.clients[id].audit(
            network,
            self.scenario.players.len(),
            self.active < self.scenario.players.len(),
            &mut self.coverage,
        );

        let mut emitted = 0;
        while let Some(packet) = self.clients[id].session.pop_outgoing() {
            emitted += 1;
            assert!(emitted <= 4096 + 2 * 128);
            let dest = IDS[..self.scenario.players.len()]
                .iter()
                .position(|&other| other == packet.destination)
                .unwrap();
            assert_ne!(id, dest);
            if dest < self.active {
                network.send(self.time, id, dest, packet.bytes, self);
            }
        }
        self.clients[id].check_known_inputs(self.scenario.players.len());
    }

    fn drained(&self, goal: u32) -> bool {
        self.clients[..self.active]
            .iter()
            .enumerate()
            .all(|(id, c)| {
                c.session.next_tick().0 == goal
                    && !c.busy()
                    && (0..self.active).all(|other| id == other || c.acked[other] == c.assigned)
            })
    }

    fn play(&mut self) {
        let mut network = Network::default();
        if self.scenario.departure {
            // All three have accepted exactly the departing player's last
            // assigned input. We can therefore require agreement without
            // assuming any protocol for reconciling different cutoffs.
            while !self.drained(LEAVE_AFTER) {
                self.step(&mut network, LEAVE_AFTER);
            }
            self.active = 2;
            self.clients[0].session.disconnect(IDS[2]).unwrap();
        }

        while self.time < self.scenario.heal_ms {
            self.step(&mut network, 400);
        }

        // No machine has even simulated the target when the network heals.
        // Stop everyone at the same tick and let the last receipts come back.
        let goal = self
            .clients
            .iter()
            .map(|c| c.session.next_tick().0)
            .max()
            .unwrap()
            + 96;
        while !self.drained(goal) {
            self.step(&mut network, goal);
        }

        // One more call lets each session correct its last predictions. Without
        // this, the test could miss a fault in the final few inputs.
        while !self.drained(goal + 1) {
            self.step(&mut network, goal + 1);
        }
        // At this point even checksums confirmed on the final correction can
        // be sent. Require every scheduled comparison through the common goal.
        // Let the entire forced replay window pass before committing the goal.
        let replay = self
            .scenario
            .players
            .iter()
            .map(|p| u32::from(p.replay))
            .max()
            .unwrap();
        let finish = goal + replay.max(2);
        while !self.drained(finish) {
            self.step(&mut network, finish);
        }
        network.check_publication(self.active, goal, self.scenario.interval);

        for c in &self.clients[..self.active] {
            assert_eq!(c.departed, self.scenario.departure);
            assert!(c.session.confirmed_until().0 >= goal);
        }
    }
}

fn simulate(scenario: &Scenario) -> Coverage {
    let mut run = Run::new(scenario);
    if let Err(failure) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| run.play())) {
        eprintln!("{scenario:?} at {}ms, {:?}", run.time, run.coverage);
        for c in &run.clients {
            eprintln!(
                "next {}, known {}, confirmed {}, assigned {}, acked {:?}, busy {}",
                c.session.next_tick(),
                c.session.inputs_known_until(),
                c.session.confirmed_until(),
                c.assigned,
                c.acked,
                c.busy()
            );
        }
        std::panic::resume_unwind(failure);
    }
    run.coverage
}

#[hegel::test]
fn delivery_recovers(tc: TestCase) {
    simulate(&Scenario::draw(&tc, 2)).record(&tc);
}

#[hegel::test]
fn three_clients_with_changing_delay(tc: TestCase) {
    simulate(&Scenario::draw(&tc, 3)).record(&tc);
}

#[test]
fn sustained_faults() {
    // Pin useful compound histories. These runs are independent of Hegel's
    // case selection, so a change to the simulator cannot quietly lose them.
    for (seed, count) in [(3, 3), (5, 3), (7, 2)] {
        let result = simulate(&Scenario::seeded(seed, count));
        assert!(
            result.last_varied >= 48 && result.late_loss > 0,
            "{result:?}"
        );
        assert!(result.varied * 4 > result.sent, "{result:?}");
        assert!(result.reordered > 0 && result.duplicates > 0 && result.held_then_acked);
        assert!(result.busy_timer > 0 && result.busy_packet > 0);
        assert!(result.checksums > 0 && result.stalls > 0 && result.retries > 0);
        if count == 3 {
            assert!(result.protected > 0 && result.padding > 0 && result.skips > 0);
            assert!(result.replay_correction > 0 && result.invalidated > 0 && result.replaced > 0);
            assert!(result.corrections_only > 0 && result.rollback >= 8);
        }
        eprintln!("seed {seed}: {result:?}");
    }
}
