//! Real sessions and opaque packets. No application forwarding: the machine
//! that pops a packet is always the authenticated sender at the other end.

use ggrsx::*;
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, num::NonZeroU32, time::Duration};

const A: ClientId = ClientId(10);

const B: ClientId = ClientId(2);

const C: ClientId = ClientId(40);

const D: ClientId = ClientId(7);

const DELAY: u32 = 3;

const POLICY: Admission = Admission {
    lead: 18,
    prefix: 3,
    max_lag: 32,
};

fn options() -> Options {
    Options {
        max_prediction: 8,
        joining: Some(JoinLimits {
            clients: 8,
            ticks: 512,
            bytes: 1024 * 1024,
        }),
        checksum_interval: Some(NonZeroU32::MIN),
        ..Options::default()
    }
}

// Every sample is a different command. Zero is both the prediction and the
// default; neither can accidentally reproduce a shot from another lifetime.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
struct Shot {
    life: u64,
    sampled: u32,
}

impl Input for Shot {
    fn predict(&self) -> Self {
        Self::default()
    }

    fn pad(&self) -> Self {
        Self::default()
    }

    fn can_skip(&self, _: &Self) -> bool {
        false
    }
}

struct Node {
    id: ClientId,
    life: u64,
    net: Network<Shot>,
    game: Option<Rollback<Shot>>,
    snapshots: BTreeMap<Tick, u128>,
    rows: BTreeMap<Tick, TickInputs<Shot>>,
    samples: Vec<Tick>,
    departures: Vec<(ClientId, Departure)>,
}

impl Node {
    fn new(id: ClientId, net: Network<Shot>) -> Self {
        Self {
            id,
            life: id.0,
            net,
            game: None,
            snapshots: BTreeMap::new(),
            rows: BTreeMap::new(),
            samples: Vec::new(),
            departures: Vec::new(),
        }
    }

    fn initial(id: ClientId, others: &[ClientId]) -> Self {
        let (mut game, net) = Rollback::online(id, A, others.iter().copied(), options()).unwrap();
        game.set_target_input_delay(DELAY).unwrap();
        let mut node = Self::new(id, net);
        node.game = Some(game);
        node.snapshots.insert(Tick(0), 0);
        node
    }

    fn join(id: ClientId) -> Self {
        Self::new(id, Network::join(id, A, options()).unwrap())
    }

    fn restore(&mut self, alice: &Node, seed: Tick) {
        assert_eq!(self.net.snapshot_tick(), Some(seed));
        self.snapshots.insert(seed, alice.snapshots[&seed]);
        let mut game = self.net.start_replay(seed).unwrap();
        assert!(game.catching_up());
        game.set_target_input_delay(DELAY).unwrap();
        self.game = Some(game);
    }

    fn game(&self) -> &Rollback<Shot> {
        self.game.as_ref().unwrap()
    }

    fn after_repair(&mut self, end: Tick) {
        let updates = self.net.drain_updates().collect::<Vec<_>>();
        assert!(
            updates
                .iter()
                .any(|u| matches!(u.view(), Update::Left { client: B, end: t } if t == end))
        );
        self.attempt(updates);
    }

    fn attempt(&mut self, updates: Vec<NetworkUpdate<Shot>>) {
        let game = self.game.as_mut().unwrap();
        let next = game.next_tick();
        let confirmed = game.confirmed_until();
        let turn = game
            .advance_tick(updates, || {
                self.samples.push(next);
                Shot {
                    life: self.life,
                    sampled: next.0,
                }
            })
            .unwrap();
        if let Some(assignments) = turn.assignments {
            self.net.apply(assignments);
        }

        if let Some(batch) = turn.batch {
            assert!(
                batch.start >= confirmed,
                "replayed confirmed input at {:?}",
                self.id
            );
            let mut world = self.snapshots[&batch.start];
            for step in batch.steps {
                for input in &step.inputs.clients {
                    world = world.wrapping_mul(31) ^ u128::from(input.client.0);
                    world = world.wrapping_mul(31) ^ u128::from(input.input.life);
                    world = world.wrapping_mul(31) ^ u128::from(input.input.sampled);
                }
                self.snapshots.insert(step.snapshot_tick, world);
                self.rows
                    .insert(step.snapshot_tick.checked_sub(1).unwrap(), step.inputs);
                if step.needs_checksum {
                    assert_eq!(game.submit_checksum(step.snapshot_tick, world), None);
                }
            }
        }

        if let Some(progress) = game.take_progress().unwrap() {
            self.net.apply(progress);
        }
        assert!(game.confirmed_until() >= confirmed);
    }

    fn play(&mut self) {
        if self.game.is_none() {
            return;
        }
        for _ in 0..4 {
            let next = self.game().next_tick();
            let updates = self.net.drain_updates().collect();
            self.attempt(updates);
            if !self.game().catching_up() || self.game().next_tick() == next {
                break;
            }
        }
    }

    fn check(&mut self) {
        while let Some(event) = self.net.pop_event().unwrap() {
            match event {
                Event::Disconnected { client, reason } => self.departures.push((client, reason)),
                _ => panic!("{:?}: {event:?}", self.id),
            }
        }
    }
}

// Reconstruct every confirmed row from the actual sampling calls, not from
// any receiver's input log. The departed player's last sample was delivered.
fn verify(live: &[&Node], departed: Option<&Node>, until: Tick) {
    let mut players: Vec<_> = live.iter().copied().chain(departed).collect();
    players.sort_by_key(|p| p.id);
    for p in &players {
        let start = p.game().local_start().unwrap();
        assert_eq!(p.samples.first(), Some(&start));
        for (offset, &tick) in p.samples.iter().enumerate() {
            assert_eq!(tick, start.checked_add(offset as u32).unwrap());
        }
    }

    for n in live {
        assert!(
            n.game().confirmed_until() >= until,
            "{:?} only confirmed to {}, expected {until}",
            n.id,
            n.game().confirmed_until()
        );
        assert!(n.samples.last().unwrap().checked_add(DELAY + 1).unwrap() >= until);
        assert_eq!(n.snapshots[&until], live[0].snapshots[&until]);
    }
    for tick in Tick(0).ticks_until(until) {
        let mut clients = Vec::new();
        let mut membership_changes = Vec::new();
        for p in &players {
            let start = p.samples[0];
            let end = p.samples.last().unwrap().checked_add(DELAY + 1).unwrap();
            if tick == start && start != Tick(0) {
                membership_changes.push(MembershipChange::Joined(p.id));
            }
            if tick == end {
                membership_changes.push(MembershipChange::Left(p.id));
            }
            if (start..end).contains(&tick) {
                let input = if tick - start < i64::from(DELAY) {
                    Shot::default()
                } else {
                    Shot {
                        life: p.life,
                        sampled: tick.0 - DELAY,
                    }
                };
                clients.push(ClientInput {
                    client: p.id,
                    input,
                });
            }
        }
        let expected = TickInputs {
            clients,
            membership_changes,
        };
        for n in live {
            if tick >= *n.snapshots.first_key_value().unwrap().0 {
                assert_eq!(n.rows[&tick], expected, "tick {tick} on {:?}", n.id);
            }
        }
    }
}

#[derive(Default)]
struct Links {
    now: Duration,
    shortcut: Option<(ClientId, ClientId)>,
    delay_notice: bool,
    notice: Option<Vec<u8>>,
}

impl Links {
    fn connect(&mut self, from: &mut Node, to: ClientId) {
        assert!(from.net.set_shortcut(to, true));
        self.shortcut = Some((from.id, to));
    }

    fn pop(&self, node: &mut Node) -> Option<Datagram> {
        let packet = node.net.pop_datagram()?;
        let from = node.id;
        let to = packet.destination;
        assert_ne!(from, to);
        assert!(
            from == A || to == A || self.shortcut == Some((from, to)),
            "unexpected physical path {from:?} -> {to:?}"
        );
        Some(packet)
    }

    fn run(&mut self, nodes: &mut [&mut Node], frames: usize) {
        self.run_with(nodes, frames, |_, _| true);
    }

    fn run_with(
        &mut self,
        nodes: &mut [&mut Node],
        frames: usize,
        mut pass: impl FnMut(ClientId, &Datagram) -> bool,
    ) {
        for _ in 0..frames {
            for n in &mut *nodes {
                n.play();
            }
            self.service(nodes, &mut pass);
        }
    }

    // One writable FIFO link per guest. Interleave these with datagrams,
    // including while a simulation is frozen or a snapshot is in transit.
    fn service(
        &mut self,
        nodes: &mut [&mut Node],
        mut pass: impl FnMut(ClientId, &Datagram) -> bool,
    ) {
        self.now += Duration::from_secs_f64(1.0 / 60.0);
        for n in &mut *nodes {
            n.net.handle_timeout(self.now);
        }
        for _ in 0..4096 {
            let mut busy = false;
            for i in 0..nodes.len() {
                let from = nodes[i].id;
                for j in 0..nodes.len() {
                    let to = nodes[j].id;
                    if (from == A) != (to == A)
                        && let Some(bytes) = nodes[i].net.pop_reliable(to)
                    {
                        assert!(bytes.len() <= 65535);
                        if self.delay_notice
                            && from == A
                            && to == C
                            && nodes[i].net.route(C) == Some(Route::Committed)
                        {
                            assert!(self.notice.replace(bytes).is_none());
                        } else {
                            nodes[j].net.receive_reliable(from, &bytes);
                        }
                        busy = true;
                    }
                }
                if let Some(packet) = self.pop(nodes[i]) {
                    let to = packet.destination;
                    if pass(from, &packet) {
                        let dest = nodes.iter_mut().find(|n| n.id == to).unwrap();
                        dest.net.receive_datagram(self.now, from, &packet.bytes);
                    }
                    busy = true;
                }
            }
            for n in &mut *nodes {
                n.check();
            }
            if !busy {
                return;
            }
        }
        panic!("network did not drain");
    }
}

#[test]
fn overlapping_joins_and_prediction_need_no_guest_paths() {
    let mut links = Links::default();
    let mut a = Node::initial(A, &[B]);
    let mut b = Node::initial(B, &[A]);
    links.run(&mut [&mut a, &mut b], 20);

    let seed = a.net.prepare(C, POLICY).unwrap();
    assert_eq!(a.net.prepare(D, POLICY), Ok(seed));
    let mut c = Node::join(C);
    let mut d = Node::join(D);
    let no_trial = |from, packet: &Datagram| from != A || packet.destination == B;
    links.run_with(&mut [&mut a, &mut b, &mut c, &mut d], 12, no_trial);
    assert_eq!(a.game().next_tick(), Tick(32));
    assert_eq!(b.game().next_tick(), Tick(32));
    c.restore(&a, seed);
    d.restore(&a, seed);

    // Reliable history alone must not qualify either offer. Incumbents
    // need no provisional routes to the two learners.
    links.run_with(&mut [&mut a, &mut b, &mut c, &mut d], 8, no_trial);
    for n in [&c, &d] {
        assert!(n.game().next_tick() > seed);
        assert!(n.samples.is_empty());
        assert_eq!(a.net.route(n.id), Some(Route::Preparing));
        assert_eq!(b.net.route(n.id), None);
        assert!(!b.net.set_shortcut(n.id, true));
    }

    for _ in 0..32 {
        links.run(&mut [&mut a, &mut b, &mut c, &mut d], 1);
        if [C, D]
            .iter()
            .all(|&id| a.net.route(id) == Some(Route::Committed))
        {
            break;
        }
    }
    for n in [&c, &d] {
        assert_eq!(a.net.route(n.id), Some(Route::Committed));
        assert!(n.samples.is_empty());
        assert!(n.game().next_tick() > seed);
    }

    links.run(&mut [&mut a, &mut b, &mut c, &mut d], 48);
    let missing = b.game().next_tick().checked_add(DELAY).unwrap();
    links.run_with(&mut [&mut a, &mut b, &mut c, &mut d], 6, |from, _| {
        from != B
    });
    for n in [&a, &c, &d] {
        assert!(n.game().confirmed_until() <= missing);
        assert!(n.game().next_tick() > missing);
        assert_eq!(
            n.rows[&missing].clients[0],
            ClientInput {
                client: B,
                input: Shot::default()
            }
        );
    }

    links.run(&mut [&mut a, &mut b, &mut c, &mut d], 112);
    verify(&[&a, &b, &c, &d], None, missing.checked_add(96).unwrap());
}

#[test]
fn returning_bob_replays_old_commands_without_inheriting_old_packets() {
    let mut links = Links::default();
    let mut a = Node::initial(A, &[B, C]);
    let mut old = Node::initial(B, &[A, C]);
    let mut c = Node::initial(C, &[A, B]);
    links.run(&mut [&mut a, &mut old, &mut c], 20);

    links.connect(&mut c, B);
    let mut stale = BTreeMap::new();
    links.run_with(&mut [&mut a, &mut old, &mut c], 1, |from, packet| {
        stale
            .entry((from, packet.destination))
            .or_insert_with(Vec::new)
            .push(packet.bytes.clone());
        true
    });

    // A voluntary departure ends after all three already assigned inputs.
    // Charlie and Alice have not yet played any of them.
    let end = old.game().next_tick().checked_add(DELAY).unwrap();
    old.net.leave();
    links.service(&mut [&mut a, &mut old, &mut c], |_, _| false);
    for n in [&a, &c] {
        assert_eq!(n.departures, [(B, Departure::Left)]);
    }

    // Charlie's send preference belongs to the retired connection only.
    links.shortcut = None;
    let seed = a.net.prepare(B, POLICY).unwrap();
    assert!(seed < end);
    let mut b = Node::join(B);
    b.life = 99;
    links.service(&mut [&mut a, &mut b, &mut c], |_, _| true);
    b.restore(&a, seed);
    links.run(&mut [&mut a, &mut b, &mut c], 48);
    assert!(b.samples[0] > end);
    for bytes in &stale[&(B, A)] {
        assert!(!a.net.receive_datagram(links.now, B, bytes));
    }
    for sender in [A, C] {
        for bytes in &stale[&(sender, B)] {
            assert!(!b.net.receive_datagram(links.now, sender, bytes));
        }
    }

    // This physical link is still current, but its packets can also carry
    // old Bob's inputs. They cannot count for his new lifetime.
    let before = c.net.network_stats(B).unwrap().received_until;
    for bytes in &stale[&(A, C)] {
        c.net.receive_datagram(links.now, A, bytes);
    }
    assert_eq!(c.net.network_stats(B).unwrap().received_until, before);

    links.run(&mut [&mut a, &mut b, &mut c], 112);
    verify(
        &[&a, &b, &c],
        Some(&old),
        b.samples[0].checked_add(96).unwrap(),
    );
}

#[test]
fn newly_committed_receiver_alone_saves_the_last_shot_before_announcement() {
    sole_donor(Notice::BeforeCopy, false);
}

#[test]
fn one_copy_before_notice_survives_either_promotion_order() {
    for order in [Notice::AfterCopy, Notice::AfterMarker] {
        sole_donor(order, false);
    }
}

#[test]
fn a_relay_unlocks_a_held_shortcut_before_notice_without_trial_credit() {
    sole_donor(Notice::AfterCopy, true);
}

enum Notice {
    BeforeCopy,
    AfterCopy,
    AfterMarker,
}

fn sole_donor(order: Notice, gap: bool) {
    let delay_notice = !matches!(order, Notice::BeforeCopy);
    let mut links = Links {
        delay_notice,
        ..Links::default()
    };
    let mut a = Node::initial(A, &[B, D]);
    let mut b = Node::initial(B, &[A, D]);
    let mut d = Node::initial(D, &[A, B]);
    links.run(&mut [&mut a, &mut b, &mut d], 20);

    let seed = a.net.prepare(C, POLICY).unwrap();
    let mut c = Node::join(C);
    links.service(&mut [&mut a, &mut b, &mut c, &mut d], |_, _| true);
    c.restore(&a, seed);
    for _ in 0..32 {
        links.run(&mut [&mut a, &mut b, &mut c, &mut d], 1);
        if a.net.route(C) == Some(Route::Committed) {
            break;
        }
    }
    assert_eq!(a.net.route(C), Some(Route::Committed));
    assert_eq!(c.game().local_start(), None);
    assert!(c.samples.is_empty());

    // Bob learns the decision. Charlie may still be waiting for it.
    assert_eq!(b.net.route(C), Some(Route::Committed));
    assert_eq!(links.notice.is_some(), delay_notice);
    links.connect(&mut b, C);
    let announcement = a.game().next_tick().checked_add(DELAY).unwrap();
    let shot = b.game().next_tick().checked_add(DELAY).unwrap();
    let count = if gap { 3 } else { 1 };
    let end = shot.checked_add(count).unwrap();
    let mut first_upload = None;
    let mut copy = None;
    for i in 0..count {
        b.play();
        for _ in 0..64 {
            let Some(packet) = links.pop(&mut b) else {
                break;
            };
            if packet.destination == C && i + 1 == count {
                assert!(copy.replace(packet.bytes).is_none());
            } else if packet.destination == A && i == 0 {
                first_upload = Some(packet.bytes);
            }
        }
        assert!(links.pop(&mut b).is_none(), "Bob's output did not drain");
    }

    // Deliver the only surviving copy exactly once. Dana cannot impersonate
    // its source, even though the physical generation is the same.
    let copy = copy.unwrap();
    assert!(!c.net.receive_datagram(links.now, D, &copy));
    assert_eq!(c.net.receive_datagram(links.now, B, &copy), !gap);
    if gap {
        // The last two commands need the first one. Alice receives only
        // that predecessor. Her relay must not earn a receipt for all three.
        assert!(a.net.receive_datagram(links.now, B, &first_upload.unwrap()));
        let mut filled = false;
        while let Some(packet) = links.pop(&mut a) {
            if packet.destination == C {
                filled |= c.net.receive_datagram(links.now, A, &packet.bytes);
            }
        }
        assert!(filled);
    }
    if delay_notice {
        assert_eq!(c.net.route(B), Some(Route::Preparing));
        assert!(c.net.network_stats(B).is_none());
        assert!(!c.net.set_shortcut(B, true));
        assert!(c.net.drain_updates().next().is_none());
        assert!(links.pop(&mut c).is_none(), "mixed trial receipt");
    }
    assert_eq!(
        a.net.network_stats(B).unwrap().received_until,
        shot.checked_add(u32::from(gap)).unwrap()
    );
    assert_eq!(d.net.network_stats(B).unwrap().received_until, shot);

    if matches!(order, Notice::AfterMarker) {
        a.play();
        while let Some(packet) = links.pop(&mut a) {
            if packet.destination == C {
                c.net.receive_datagram(links.now, A, &packet.bytes);
            }
        }
        assert_eq!(c.net.network_stats(B).unwrap().received_until, end);
    }

    // No more gameplay. Deliver the delayed decision ahead of Stop in FIFO
    // order. Charlie's simulation stays frozen throughout recovery.
    a.net.connection_lost(B);
    if let Some(notice) = links.notice.take() {
        links.delay_notice = false;
        c.net.receive_reliable(A, &notice);
    }
    let stats = c.net.network_stats(B).unwrap();
    assert_eq!(stats.received_until, end);
    assert_eq!(stats.shortcut_inputs, if gap { 2 } else { 1 });
    // Until the announcement Alice still uses Trial, even to fill the gap.
    assert_eq!(stats.relayed_inputs, 0);
    links.service(&mut [&mut a, &mut c, &mut d], |_, _| false);
    for n in [&mut a, &mut d] {
        assert_eq!(n.departures, [(B, Departure::Lost)]);
        n.after_repair(end);
    }
    links.service(&mut [&mut a, &mut c, &mut d], |_, _| true);
    links.run(&mut [&mut a, &mut c, &mut d], 144);
    assert_eq!(
        c.samples[0],
        announcement.checked_add(u32::from(POLICY.lead)).unwrap()
    );
    verify(
        &[&a, &c, &d],
        Some(&b),
        c.samples[0].checked_add(96).unwrap(),
    );
}

#[test]
fn a_fast_copy_can_win_without_replacing_alices_feed() {
    let mut links = Links::default();
    let mut a = Node::initial(A, &[B, C]);
    let mut b = Node::initial(B, &[A, C]);
    let mut c = Node::initial(C, &[A, B]);
    links.run(&mut [&mut a, &mut b, &mut c], 20);

    assert!(!a.net.set_shortcut(B, true));
    for id in [A, B, D] {
        assert!(!b.net.set_shortcut(id, true));
    }
    links.connect(&mut b, C);
    let missing = b.game().next_tick().checked_add(DELAY).unwrap();
    links.run_with(&mut [&mut a, &mut b, &mut c], 6, |from, packet| {
        (from, packet.destination) != (B, A)
    });
    assert_eq!(a.net.network_stats(B).unwrap().received_until, missing);
    assert!(b.net.network_stats(A).unwrap().acked_until <= missing);
    let before = c.net.network_stats(B).unwrap();
    assert!(before.received_until > missing);
    assert_eq!(before.shortcut_inputs, 6);
    assert_eq!(before.relayed_inputs, u64::from(missing.0));
    assert_eq!(before.shortcut_round_trip, None);
    assert_eq!(a.game().confirmed_until(), missing);
    assert!(c.game().confirmed_until() > missing);

    // The shortcut goes silent without notification. Bob uploads again;
    // Charlie must merge the duplicates and keep receiving fresh commands.
    links.run_with(&mut [&mut a, &mut b, &mut c], 112, |from, packet| {
        (from, packet.destination) != (B, C)
    });
    assert!(b.net.set_shortcut(C, false));
    links.shortcut = None;
    links.run(&mut [&mut a, &mut b, &mut c], 2);
    let after = c.net.network_stats(B).unwrap();
    assert_eq!(after.shortcut_inputs, before.shortcut_inputs);
    assert_eq!(after.relayed_inputs - before.relayed_inputs, 114);
    verify(&[&a, &b, &c], None, missing.checked_add(96).unwrap());
}

#[test]
fn alice_repairs_a_lagging_receiver_with_no_gameplay_or_shortcuts() {
    let mut links = Links::default();
    let mut a = Node::initial(A, &[B, C]);
    let mut b = Node::initial(B, &[A, C]);
    let mut c = Node::initial(C, &[A, B]);
    links.run(&mut [&mut a, &mut b, &mut c], 20);

    let missing = b.game().next_tick().checked_add(DELAY).unwrap();
    links.run_with(&mut [&mut a, &mut b, &mut c], 6, |_, packet| {
        packet.destination != C
    });
    let end = b.game().next_tick().checked_add(DELAY).unwrap();
    assert_eq!(a.net.network_stats(B).unwrap().received_until, end);
    assert_eq!(c.net.network_stats(B).unwrap().received_until, missing);
    assert!(c.game().next_tick() > missing);

    b.net.leave();
    links.service(&mut [&mut a, &mut b, &mut c], |_, _| false);
    for n in [&mut a, &mut c] {
        assert_eq!(n.departures, [(B, Departure::Left)]);
        n.after_repair(end);
    }
    // Bob's prediction is corrected even though Alice's own stream still
    // has a gap. This cannot be a late retransmission over gameplay.
    assert_eq!(c.rows[&missing].clients[0].input.life, b.life);
    links.service(&mut [&mut a, &mut c], |_, _| true);
    links.run(&mut [&mut a, &mut c], 112);
    verify(&[&a, &c], Some(&b), end.checked_add(96).unwrap());
}
