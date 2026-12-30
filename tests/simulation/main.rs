//! Drive `Rollback` and `Network` independently on a deterministic clock.
//! No thread, wall clock, or expected result chooses the next operation.

mod admission;
mod checksums;
mod client;
mod coverage;
mod departures;
mod distribution;
mod edges;
mod leave;
mod link;
mod mesh;
mod model;
mod scenario;
mod wire;

use coverage::Coverage;
use ggrsx::Departure;
use hegel::{TestCase, generators as gs};
use link::{Link, Packet};
use mesh::Mesh;
use scenario::{IDS, Scenario, choice};
use std::collections::BTreeMap;

/// A reliable writer takes a single whole message, then remains occupied
/// until delivery. Different directions have independent backpressure.
struct Write {
    due: u64,
    bytes: Vec<u8>,
}

#[derive(Default)]
struct Transport {
    links: [[Link; 4]; 4],
    writers: BTreeMap<(usize, usize), Write>,
    arrivals: BTreeMap<u64, Vec<Packet>>,
}

impl Transport {
    fn send(&mut self, mesh: &mut Mesh, id: usize) {
        for packet in mesh.packets(id) {
            let dest = packet.dest;
            let settings = &mesh.settings;
            let (delay, duplicate) = if (settings.start_ms..settings.heal_ms).contains(&mesh.time) {
                mesh.coverage.varied += 1;
                let tip = mesh.nodes[id].game.completed;
                mesh.coverage.last_varied = mesh.coverage.last_varied.max(tip);
                let Some(delivery) = self.links[id][dest].faults(mesh.time, settings, &packet)
                else {
                    mesh.coverage.dropped += 1;
                    mesh.coverage.late_loss += u64::from(tip >= 32);
                    if let Some(ack) = packet.receipt()
                        && ack > mesh.nodes[dest].incoming[id].ack
                    {
                        self.links[dest][id].withheld.get_or_insert(ack);
                    }
                    continue;
                };
                delivery
            } else {
                (1, None)
            };

            let poll = settings.players[dest].poll_ms;
            if let Some(extra) = duplicate {
                mesh.coverage.duplicates += 1;
                self.arrivals
                    .entry((mesh.time + extra).div_ceil(poll) * poll)
                    .or_default()
                    .push(packet.clone());
            }
            self.arrivals
                .entry((mesh.time + delay).div_ceil(poll) * poll)
                .or_default()
                .push(packet);
        }
    }

    fn write(&mut self, mesh: &mut Mesh, from: usize, to: usize) {
        if self.writers.contains_key(&(from, to)) {
            return;
        }
        let Some(bytes) = mesh.pop(from, to) else {
            return;
        };
        let link = choice(mesh.settings.seed ^ 0x2222, (4 * from + to) as u64);
        let wait = if mesh.time < mesh.settings.heal_ms {
            1 + choice(link, mesh.time) % 180
        } else {
            1
        };
        mesh.coverage.longest_writer_wait = mesh.coverage.longest_writer_wait.max(wait);
        self.writers.insert(
            (from, to),
            Write {
                due: mesh.time + wait,
                bytes,
            },
        );
    }

    fn reliable(&mut self, mesh: &mut Mesh) {
        let ready: Vec<_> = self
            .writers
            .iter()
            .filter_map(|(&pair, w)| (w.due == mesh.time).then_some(pair))
            .collect();
        for (from, to) in ready {
            let write = self.writers.remove(&(from, to)).unwrap();
            if mesh.nodes[from].active && mesh.nodes[to].active {
                mesh.deliver(from, to, &write.bytes);
            }
        }
    }

    fn gameplay(&mut self, mesh: &mut Mesh, ties: u64) {
        let mut arrivals = self.arrivals.remove(&mesh.time).unwrap_or_default();
        if ties & 1 != 0 {
            arrivals.reverse();
        }
        let mut grouped = [0; 4];
        for packet in arrivals {
            let dest = packet.dest;
            let source = packet.source;
            if !mesh.nodes[dest].active {
                continue;
            }
            let link = &mut self.links[source][dest];
            mesh.coverage.reordered += u64::from(packet.sequence < link.latest);
            link.latest = link.latest.max(packet.sequence);
            let reverse = &mut self.links[dest][source];
            if ties & 8 == 0 {
                mesh.receive(&packet);
            } else {
                mesh.arrive(&packet);
                grouped[dest] += 1;
            }
            if let Some(needed) = reverse.withheld
                && mesh.nodes[dest].incoming[source].ack >= needed
            {
                mesh.coverage.held_then_acked = true;
                reverse.withheld = None;
            }
        }
        for (id, received) in grouped.into_iter().enumerate() {
            if received != 0 {
                mesh.coverage.grouped += u64::from(received > 1);
                mesh.check(id);
            }
        }
    }

    fn step(&mut self, mesh: &mut Mesh, limit: u32) {
        mesh.coverage.steps += 1;
        assert!(
            mesh.coverage.steps < 100_000,
            "no progress between deadlines"
        );
        let mut next = self.arrivals.keys().next().copied().unwrap_or(u64::MAX);
        if mesh.time < mesh.settings.heal_ms {
            next = next.min(mesh.settings.heal_ms);
        }
        if let Some((at, _)) = mesh.settings.losses.first() {
            next = next.min(*at);
        }
        for writer in self.writers.values() {
            next = next.min(writer.due);
        }
        for node in mesh.nodes.iter().filter(|n| n.active) {
            if let Some(work) = &node.game.work {
                next = next.min(work.finish);
            } else if node.game.completed < limit {
                next = next.min(node.game.due);
            }
            if let Some(due) = node.next_delivery() {
                next = next.min(due);
            }
            if let Some(mail) = node.game.outbox.front() {
                next = next.min(mail.due);
            }
            if let Some(due) = node.net.next_timeout() {
                next = next.min((due.as_millis() as u64).saturating_sub(node.offset));
            }
        }
        mesh.time = next.max(mesh.time);
        assert!(
            mesh.time < mesh.settings.heal_ms + 60_000,
            "recovery deadline passed"
        );
        let ties = choice(mesh.settings.seed ^ 0x3333, mesh.time);
        let early = ties & 2 != 0;
        for (id, node) in mesh.nodes.iter().enumerate() {
            if node.active
                && node
                    .game
                    .work
                    .as_ref()
                    .is_some_and(|w| w.finish <= mesh.time)
                && self
                    .arrivals
                    .get(&mesh.time)
                    .is_some_and(|packets| packets.iter().any(|p| p.dest == id))
            {
                mesh.coverage.simultaneous[usize::from(early)] += 1;
            }
        }
        if early {
            for id in 0..mesh.nodes.len() {
                if mesh.nodes[id].active
                    && mesh.nodes[id]
                        .game
                        .work
                        .as_ref()
                        .is_some_and(|w| w.finish <= mesh.time)
                {
                    mesh.finish(id);
                }
            }
        }
        while mesh
            .settings
            .losses
            .first()
            .is_some_and(|&(at, _)| at <= mesh.time)
        {
            let (_, id) = mesh.settings.losses.remove(0);
            mesh.remove(id, Departure::Lost);
        }
        if ties & 4 != 0 {
            self.reliable(mesh);
        }
        self.gameplay(mesh, ties);
        if ties & 4 == 0 {
            self.reliable(mesh);
        }

        let count = mesh.nodes.len();
        for turn in 0..count {
            let id = (turn + ties as usize % count) % count;
            if !mesh.nodes[id].active {
                continue;
            }
            mesh.nodes[id].publish(mesh.time);
            let node = &mesh.nodes[id];
            if node
                .net
                .next_timeout()
                .is_some_and(|at| at <= node.now(mesh.time))
            {
                mesh.timer(id);
            }
            self.send(mesh, id);
            if mesh.nodes[id]
                .game
                .work
                .as_ref()
                .is_some_and(|w| w.finish <= mesh.time)
            {
                mesh.finish(id);
            }
            let game = &mesh.nodes[id].game;
            if game.work.is_none() && game.completed < limit && game.due <= mesh.time {
                mesh.issue(id);
            }
            while mesh.nodes[id]
                .game
                .outbox
                .front()
                .is_some_and(|m| m.due <= mesh.time)
            {
                mesh.apply(id);
                self.send(mesh, id);
            }
            if id != 0 {
                self.write(mesh, id, 0);
                self.write(mesh, 0, id);
            }
        }
    }

    fn resume_at(&mut self, now: u64) {
        for writer in self.writers.values_mut() {
            writer.due = writer.due.max(now);
        }
        let paused: Vec<_> = self.arrivals.range(..now).map(|(&at, _)| at).collect();
        for at in paused {
            let packets = self.arrivals.remove(&at).unwrap();
            self.arrivals.entry(now).or_default().extend(packets);
        }
    }

    fn drained(&self, mesh: &Mesh, limit: u32) -> bool {
        self.writers.is_empty()
            && mesh.nodes.iter().enumerate().all(|(id, node)| {
                !node.active
                    || (node.game.completed == limit
                        && node.game.work.is_none()
                        && node.game.outbox.is_empty()
                        && node.next_delivery().is_none()
                        && node.reports.is_empty()
                        && mesh.nodes.iter().enumerate().all(|(i, peer)| {
                            if !peer.active {
                                // Even an early publisher must finish the FIFO exchange.
                                node.closed[i] && (id == 0 || node.committed(i))
                            } else {
                                i == id
                                    || (peer.incoming[id].until == node.assigned
                                        && if id == 0 || i == 0 {
                                            node.incoming[i].ack == node.assigned
                                        } else {
                                            mesh.possession[i][id] == node.assigned
                                        })
                            }
                        }))
            })
    }

    fn heal(&mut self, mesh: &mut Mesh) {
        let furthest = mesh
            .nodes
            .iter()
            .map(|n| n.game.rollback.next_tick().0)
            .max()
            .unwrap();
        let last_possible_end = mesh
            .nodes
            .iter()
            .filter(|n| !n.active)
            .map(|n| n.game.assigned())
            .max()
            .unwrap_or(0);
        let goal = (furthest + 96).max(last_possible_end + 1);
        let replay = mesh
            .settings
            .players
            .iter()
            .map(|p| u32::from(p.replay))
            .max()
            .unwrap();
        // Everyone has received the previous inputs before the final attempt.
        // That attempt incorporates the tail even if the sender ran ahead.
        for limit in [goal + replay, goal + replay + 1] {
            while !self.drained(mesh, limit) {
                self.step(mesh, limit);
            }
        }
        for (id, node) in mesh.nodes.iter().enumerate() {
            assert_eq!(node.active, mesh.reference.ends[id].is_none());
            if !node.active {
                continue;
            }
            assert!(node.game.committed >= goal);
            for (i, end) in mesh.reference.ends.iter().enumerate() {
                if let Some(end) = end {
                    assert!(node.closed[i] && node.incoming[i].until == *end);
                }
            }
            if id != 0 && mesh.settings.interval > 0 {
                let interval = mesh.settings.interval;
                let wanted = (goal / interval) * interval;
                if wanted > 0 {
                    assert!(node.sent_checksums.last().unwrap().0 >= wanted);
                }
            }
        }
    }
}

fn simulate(settings: Scenario) -> (Coverage, Transport) {
    let mut mesh = Mesh::new(settings.clone());
    let mut transport = Transport::default();
    if let Err(failure) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        while mesh.time < settings.heal_ms {
            transport.step(&mut mesh, 512);
        }
        assert!(mesh.settings.losses.is_empty());
        for (id, node) in mesh.nodes.iter().enumerate() {
            assert_eq!(
                node.active,
                !settings.losses.iter().any(|&(_, lost)| lost == id)
            );
        }
        transport.heal(&mut mesh);
    })) {
        eprintln!("{settings:?} at {} ms: {:?}", mesh.time, mesh.coverage);
        for (id, n) in mesh.nodes.iter().enumerate() {
            eprintln!(
                "{:?}: active {}, completed {}, issued {}, committed {}, assigned {}, published {:?}",
                IDS[id],
                n.active,
                n.game.completed,
                n.game.rollback.next_tick(),
                n.game.committed,
                n.assigned,
                n.published
            );
        }
        std::panic::resume_unwind(failure);
    }
    (mesh.coverage, transport)
}

#[hegel::test]
fn delivery_recovers(tc: TestCase) {
    simulate(Scenario::draw(&tc, 2)).0.record(&tc);
}

#[hegel::test]
fn changing_delay_in_a_mesh(tc: TestCase) {
    simulate(Scenario::draw(&tc, 3)).0.record(&tc);
}

#[hegel::test]
fn removals_during_faults(tc: TestCase) {
    let count = if tc.draw(gs::booleans()) { 3 } else { 4 };
    let mut settings = Scenario::draw(&tc, count);
    let survivor = tc.draw(gs::integers::<usize>().min_value(1).max_value(count - 1));
    for guest in 1..count {
        if guest == survivor {
            continue;
        }
        let at = tc.draw(
            gs::integers::<u64>()
                .min_value(settings.start_ms)
                .max_value(settings.heal_ms - 1),
        );
        settings.losses.push((at, guest));
    }
    settings.losses.sort();
    let coverage = simulate(settings).0;
    assert!(coverage.departures >= 2 * (count - 2) as u64);
    coverage.record(&tc);
}

#[test]
fn sustained_directional_faults() {
    let (c, transport) = simulate(Scenario::seeded(9, 3));
    eprintln!("{c:?}");
    for i in 0..3 {
        for j in 0..3 {
            if i == j {
                continue;
            }
            let link = &transport.links[i][j];
            assert_eq!(link.windows, 15);
            assert!(link.losses.count_ones() >= 2);
            assert!(link.delays.count_ones() >= 4);
            assert_ne!(link.delays, transport.links[j][i].delays);
        }
    }
    assert!(c.last_varied >= 32 && c.late_loss > 0 && c.varied * 4 > c.sent);
    assert!(c.reordered > 0 && c.duplicates > 0 && c.held_then_acked);
    assert!(c.busy_timer > 0 && c.busy_packet > 0 && c.longest_writer_wait > 100);
    assert!(c.checksums > 0 && c.stalls > 0 && c.retries > 0 && c.evictions > 96);
    assert!(c.protected > 0 && c.padding > 0 && c.skips > 0);
    assert!(c.replay_correction > 0 && c.invalidated > 0 && c.replaced > 0);
    assert!(c.coalesced > 0 && c.delayed_local > 0 && c.stale_attempts > 0 && c.grouped > 0);
    assert!(!c.simultaneous.contains(&0));
}
