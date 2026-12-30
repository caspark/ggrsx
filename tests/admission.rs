//! Real sessions with independent FIFO control links, direct datagrams, and
//! a game that keeps the inputs of each execution for comparison on replay.

use ggrsx::*;
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    num::{NonZeroU16, NonZeroU32},
    time::Duration,
};

const A: ClientId = ClientId(100);

const B: ClientId = ClientId(2);

const C: ClientId = ClientId(47);

const D: ClientId = ClientId(u64::MAX);

const POLICY: Admission = Admission {
    lead: 5,
    prefix: 2,
    max_lag: 30,
};

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
struct Press(u32);

impl Input for Press {
    fn predict(&self) -> Self {
        Self(0)
    }

    fn pad(&self) -> Self {
        Self(0)
    }

    fn can_skip(&self, _: &Self) -> bool {
        self.0 == 0
    }
}

fn options() -> Options {
    Options {
        joining: Some(JoinLimits {
            clients: 8,
            ticks: 1000,
            bytes: 1024 * 1024,
        }),
        checksum_interval: Some(NonZeroU32::MIN),
        ..Options::default()
    }
}

struct Node {
    id: ClientId,
    net: Network<Press>,
    game: Option<Rollback<Press>>,
    played: BTreeMap<Tick, TickInputs<Press>>,
    samples: Vec<Tick>,
}

impl Node {
    fn initial(id: ClientId, others: &[ClientId], opts: Options) -> Self {
        let (game, net) = Rollback::online(id, A, others.iter().copied(), opts).unwrap();
        Self {
            id,
            net,
            game: Some(game),
            played: BTreeMap::new(),
            samples: Vec::new(),
        }
    }

    fn join(id: ClientId, opts: Options) -> Self {
        Self {
            id,
            net: Network::join(id, A, opts).unwrap(),
            game: None,
            played: BTreeMap::new(),
            samples: Vec::new(),
        }
    }

    fn restore(&mut self, tick: Tick) {
        assert_eq!(self.net.snapshot_tick(), Some(tick));
        assert!(
            self.net
                .start_replay(tick.checked_add(1).unwrap())
                .is_none()
        );
        self.game = self.net.start_replay(tick);
        assert!(self.game.as_ref().unwrap().catching_up());
        assert!(self.net.start_replay(tick).is_none());
    }

    fn step(&mut self) -> Option<Tick> {
        let updates = self.net.drain_updates().collect::<Vec<_>>();
        self.step_with(updates)
    }

    fn step_with(
        &mut self,
        updates: impl IntoIterator<Item = NetworkUpdate<Press>>,
    ) -> Option<Tick> {
        let game = self.game.as_mut().unwrap();
        let next = game.next_tick();
        let attempt = game
            .advance_tick(updates, || {
                self.samples.push(next);
                Press(next.0 + 1)
            })
            .unwrap();
        if let Some(assignments) = attempt.assignments {
            self.net.apply(assignments);
        }
        let start = attempt.batch.as_ref().map(|b| b.start);
        if let Some(batch) = attempt.batch {
            for step in batch.steps {
                let tick = step.snapshot_tick.checked_sub(1).unwrap();
                if step.needs_checksum {
                    let sum = step.inputs.clients.iter().fold(0u128, |sum, c| {
                        sum.wrapping_mul(31) ^ u128::from(c.client.0) ^ u128::from(c.input.0)
                    });
                    assert_eq!(game.submit_checksum(step.snapshot_tick, sum), None);
                }
                self.played.insert(tick, step.inputs);
            }
        }
        if let Some(progress) = game.take_progress().unwrap() {
            self.net.apply(progress);
        }
        start
    }

    fn check(&mut self) {
        while let Some(event) = self.net.pop_event().unwrap() {
            assert!(
                matches!(event, Event::Disconnected { .. }),
                "{:?}: {event:?}",
                self.id
            );
        }
    }
}

fn service(nodes: &mut [&mut Node], now: u64) {
    let time = Duration::from_millis(now * 100);
    for n in &mut *nodes {
        n.net.handle_timeout(time);
    }
    for _ in 0..100 {
        let mut active = false;
        for i in 0..nodes.len() {
            let id = nodes[i].id;
            for j in 0..nodes.len() {
                let dest = nodes[j].id;
                if i != j
                    && (id == A || dest == A)
                    && let Some(bytes) = nodes[i].net.pop_reliable(dest)
                {
                    assert!(bytes.len() <= 65535);
                    nodes[j].net.receive_reliable(id, &bytes);
                    nodes[j].check();
                    active = true;
                }
            }
            while let Some(packet) = nodes[i].net.pop_datagram() {
                if let Some(node) = nodes.iter_mut().find(|n| n.id == packet.destination) {
                    node.net.receive_datagram(time, id, &packet.bytes);
                    node.check();
                    active = true;
                }
            }
            nodes[i].check();
        }
        if !active {
            return;
        }
    }
    panic!("a control or datagram exchange never drained");
}

fn compare(nodes: &[&Node], from: Tick, until: Tick) {
    for n in nodes {
        assert!(n.game.as_ref().unwrap().confirmed_until() >= until);
    }
    for t in from.ticks_until(until) {
        for n in &nodes[1..] {
            assert_eq!(nodes[0].played[&t], n.played[&t], "tick {t} at {:?}", n.id);
        }
    }
}

#[test]
fn simultaneous_preparations_handover_and_replay_without_local_aliases() {
    let opts = Options {
        sync_test: SyncTest::Replay {
            distance: NonZeroU16::new(3).unwrap(),
            verify: true,
        },
        ..options()
    };
    let mut a = Node::initial(A, &[B], opts);
    let mut b = Node::initial(B, &[A], opts);
    let mut c = Node::join(C, opts);
    let mut d = Node::join(D, opts);
    for now in 0..10 {
        a.step();
        b.step();
        service(&mut [&mut a, &mut b], now);
    }
    let seed = a.net.prepare(D, POLICY).unwrap();
    assert_eq!(seed, Tick(7));
    assert_eq!(a.net.prepare(C, POLICY), Ok(seed));
    assert_eq!(a.net.prepare(D, POLICY), Err(PrepareError::InUse));
    for now in 10..24 {
        a.step();
        b.step();
        service(&mut [&mut a, &mut b, &mut d, &mut c], now);
        assert_eq!(a.game.as_ref().unwrap().next_tick(), Tick(now as u32 + 1));
        assert!(a.net.network_stats(C).is_none());
    }
    c.restore(seed);
    d.restore(seed);
    for n in [&mut c, &mut d] {
        assert_eq!(n.step(), Some(seed));
        for _ in 0..30 {
            n.step();
        }
        assert!(n.samples.is_empty());
        assert_eq!(n.game.as_ref().unwrap().next_tick(), Tick(20));
    }
    let mut first = None;
    let mut both = None;
    for now in 24..70 {
        service(&mut [&mut a, &mut b, &mut c, &mut d], now);
        if [C, D]
            .iter()
            .any(|&id| a.net.route(id) == Some(Route::Committed))
        {
            first.get_or_insert(now);
        }
        if [C, D]
            .iter()
            .all(|&id| a.net.route(id) == Some(Route::Committed))
        {
            both.get_or_insert(now);
        }
        for n in [&mut a, &mut b, &mut c, &mut d] {
            for _ in 0..10 {
                n.step();
                if !n.game.as_ref().unwrap().catching_up() {
                    break;
                }
            }
        }
    }
    assert!(both.unwrap() < first.unwrap() + u64::from(POLICY.lead));
    compare(&[&a, &b, &c, &d], seed, Tick(59));
    for n in [&c, &d] {
        let start = n.game.as_ref().unwrap().local_start().unwrap();
        assert_eq!(n.samples[0], start);
        assert!(
            n.played[&start]
                .membership_changes
                .contains(&MembershipChange::Joined(n.id))
        );
        for tick in start.ticks_until(start.checked_add(3).unwrap()) {
            let value = &n.played[&tick]
                .clients
                .iter()
                .find(|input| input.client == n.id)
                .unwrap()
                .input;
            assert_eq!(
                *value,
                if tick - start < 2 {
                    Press(0)
                } else {
                    Press(start.0 + 1)
                }
            );
        }
    }
}

#[test]
fn reuse_keeps_future_retired_commands_and_rejects_old_datagrams_both_ways() {
    let opts = Options {
        sync_test: SyncTest::Replay {
            distance: NonZeroU16::MIN,
            verify: true,
        },
        ..options()
    };
    let mut a = Node::initial(A, &[B], opts);
    let mut old = Node::initial(B, &[A], opts);
    old.game
        .as_mut()
        .unwrap()
        .set_target_input_delay(8)
        .unwrap();
    for now in 0..4 {
        a.step();
        old.step();
        service(&mut [&mut a, &mut old], now);
    }
    a.step();
    old.step();
    let stale_a = a.net.pop_datagram().unwrap();
    let stale_b = old.net.pop_datagram().unwrap();
    assert!(
        a.net
            .receive_datagram(Duration::from_secs(1), B, &stale_b.bytes)
    );
    a.net.connection_lost(B);
    let mut b = Node::join(B, opts);
    let seed = a.net.prepare(B, Admission { lead: 8, ..POLICY }).unwrap();
    assert_eq!(seed, Tick(4));
    service(&mut [&mut a, &mut b], 10);
    b.restore(seed);
    b.step();
    service(&mut [&mut a, &mut b], 10);
    service(&mut [&mut a, &mut b], 11);
    // All routes work but the next slot would join exactly at the old end.
    assert_eq!(a.net.route(B), Some(Route::Preparing));
    assert_eq!(a.net.replayed_until(B), Some(seed));
    for now in 12..57 {
        service(&mut [&mut a, &mut b], now);
        assert!(
            !a.net
                .receive_datagram(Duration::from_secs(6), B, &stale_b.bytes)
        );
        assert!(
            !b.net
                .receive_datagram(Duration::from_secs(6), A, &stale_a.bytes)
        );
        a.step();
        b.step();
        if now == 14 {
            assert!(a.net.network_stats(B).is_some());
        }
    }
    assert_eq!(b.played[&Tick(12)].clients[0].input, Press(5));
    assert_eq!(
        b.played[&Tick(13)].membership_changes,
        [MembershipChange::Left(B)]
    );
    assert_eq!(b.samples[0], Tick(14));
    assert_eq!(
        b.played[&b.samples[0]].membership_changes,
        [MembershipChange::Joined(B)]
    );
    compare(&[&a, &b], seed, Tick(40));
}

#[test]
fn cancellation_and_expired_history_do_not_stop_a_solo_game() {
    let opts = Options {
        joining: Some(JoinLimits {
            clients: 3,
            ticks: 3,
            bytes: 2048,
        }),
        ..options()
    };
    let mut a = Node::initial(A, &[], opts);
    let mut b = Node::join(B, opts);
    let seed = a.net.prepare(B, POLICY).unwrap();
    service(&mut [&mut a, &mut b], 0);
    for _ in 0..30 {
        a.step();
    }
    let cancel = a.net.pop_reliable(B).unwrap();
    b.net.receive_reliable(A, &cancel);
    assert!(matches!(b.net.pop_event(), Ok(Some(Event::Cancelled))));
    assert!(b.net.start_replay(seed).is_none());
    assert_eq!(a.net.route(B), None);
    assert_eq!(a.net.prepare(B, POLICY), Ok(Tick(30)));
    a.net.receive_reliable(B, &[255]);
    assert_eq!(a.net.route(B), None);
    assert!(a.net.pop_reliable(B).is_some());
    assert!(a.net.prepare(C, POLICY).is_ok());
    assert!(a.net.cancel(C));
    assert!(!a.net.cancel(C));
    for _ in 0..500 {
        a.step();
    }
    a.check();
    assert_eq!(a.game.unwrap().confirmed_until(), Tick(530));
}

fn solo_offer(policy: Admission) -> (Node, Node) {
    let mut a = Node::initial(A, &[], options());
    let mut b = Node::join(B, options());
    for _ in 0..3 {
        a.step();
    }
    let seed = a.net.prepare(B, policy).unwrap();
    service(&mut [&mut a, &mut b], 0);
    b.restore(seed);
    b.step();
    a.step();
    (a, b)
}

#[test]
fn deadline_uses_the_first_record_of_a_fill_and_keeps_a_preannouncement_loss() {
    for prefix in [0, 127] {
        let lead = 255 - prefix;
        let (mut a, mut b) = solo_offer(Admission {
            lead,
            prefix,
            ..POLICY
        });
        service(&mut [&mut a, &mut b], 1);
        service(&mut [&mut a, &mut b], 2);
        let updates = a.net.drain_updates().collect::<Vec<_>>();
        assert!(matches!(
            updates[0].view(),
            Update::Admitted {
                client: B,
                latest: Tick(4)
            }
        ));
        assert!(!a.net.cancel(B));
        a.net.connection_lost(B);
        assert_eq!(a.net.drain_updates().count(), 0);
        let r = a.game.as_mut().unwrap();
        r.set_target_input_delay(5).unwrap();
        let turn = r.advance_tick(updates, || Press(5)).unwrap();
        a.net.apply(turn.assignments.unwrap());
        assert_eq!(r.local_input(Tick(4)), Some(&Press(0)));
        assert_eq!(r.local_input(Tick(9)), Some(&Press(5)));
        let step = &turn.batch.unwrap().steps[0];
        r.submit_checksum(step.snapshot_tick, 5);
        a.net.apply(r.take_progress().unwrap().unwrap());
        for _ in 5..262 {
            a.step();
        }
        a.check();
        let join = Tick(4 + u32::from(lead));
        for t in Tick(5).ticks_until(Tick(262)) {
            let actual = &a.played[&t];
            if t >= join && t < Tick(259) {
                assert_eq!(
                    actual.clients[0],
                    ClientInput {
                        client: B,
                        input: Press(0)
                    }
                );
            } else {
                assert_eq!(actual.clients.len(), 1);
            }
            let changes = if prefix != 0 && t == join {
                vec![MembershipChange::Joined(B)]
            } else if prefix != 0 && t == Tick(259) {
                vec![MembershipChange::Left(B)]
            } else {
                vec![]
            };
            assert_eq!(actual.membership_changes, changes, "tick {t}");
        }
    }
}

#[test]
fn queued_unmarked_deadline_expires_before_billing_a_solo_backlog() {
    let (mut a, mut b) = solo_offer(Admission {
        lead: 255,
        prefix: 0,
        ..POLICY
    });
    let mut queued = Vec::new();
    let r = a.game.as_mut().unwrap();
    for _ in 0..520 {
        let turn = r.advance_tick([], Press::default).unwrap();
        queued.push(turn.assignments.unwrap());
        r.submit_checksum(turn.batch.unwrap().steps[0].snapshot_tick, 0);
        queued.push(r.take_progress().unwrap().unwrap());
    }
    service(&mut [&mut a, &mut b], 1);
    service(&mut [&mut a, &mut b], 2);
    assert_eq!(a.net.route(B), Some(Route::Committed));
    for update in queued {
        a.net.apply(update);
    }
    assert_eq!(a.net.route(B), None);
    assert!(matches!(
        a.net.pop_event(),
        Ok(Some(Event::Disconnected { client: B, .. }))
    ));
    let updates = a.net.drain_updates().collect::<Vec<_>>();
    assert_eq!(updates.len(), 1);
    assert!(matches!(
        updates[0].view(),
        Update::Admitted {
            client: B,
            latest: Tick(4)
        }
    ));
    let next = a
        .game
        .as_mut()
        .unwrap()
        .advance_tick(updates, Press::default)
        .unwrap();
    assert_eq!(next.batch.unwrap().steps[0].inputs.clients.len(), 1);
}

#[test]
fn old_round_ack_and_packets_cannot_vote_on_a_replacement_cut() {
    let (mut a, mut b) = solo_offer(Admission {
        max_lag: 2,
        ..POLICY
    });
    while let Some(bytes) = b.net.pop_reliable(A) {
        a.net.receive_reliable(B, &bytes);
    }
    while let Some(bytes) = a.net.pop_reliable(B) {
        b.net.receive_reliable(A, &bytes);
    }
    controls(&mut b, &mut a);
    assert!(a.net.pop_reliable(B).is_none());
    let data = a.net.pop_datagram().unwrap();
    assert!(b.net.receive_datagram(Duration::ZERO, A, &data.bytes));
    let receipt = b.net.pop_datagram().unwrap();
    for _ in 0..4 {
        a.step();
    }
    // Service only reliable traffic until the learner has completed replay
    // again, then deliver the datagrams from the discarded cut.
    for _ in 0..5 {
        while let Some(bytes) = a.net.pop_reliable(B) {
            b.net.receive_reliable(A, &bytes);
        }
        for _ in 0..8 {
            b.step();
        }
        while let Some(bytes) = b.net.pop_reliable(A) {
            a.net.receive_reliable(B, &bytes);
        }
    }
    assert_eq!(b.game.as_ref().unwrap().next_tick(), Tick(7));
    assert!(b.samples.is_empty());
    let fresh = a.net.pop_datagram().unwrap();
    assert!(!a.net.receive_datagram(Duration::ZERO, B, &receipt.bytes));
    assert!(!b.net.receive_datagram(Duration::ZERO, A, &data.bytes));
    assert!(a.net.pop_reliable(B).is_none());
    assert_eq!(a.net.route(B), Some(Route::Preparing));
    assert!(b.net.receive_datagram(Duration::ZERO, A, &fresh.bytes));
    service(&mut [&mut a, &mut b], 5);
    assert_eq!(a.net.route(B), Some(Route::Committed));
}

#[test]
fn marker_beats_commit_notice_and_zero_prefix_starts_sampling_immediately() {
    let (mut a, mut b) = solo_offer(Admission {
        lead: 0,
        prefix: 0,
        ..POLICY
    });
    while let Some(bytes) = b.net.pop_reliable(A) {
        a.net.receive_reliable(B, &bytes);
    }
    while let Some(bytes) = a.net.pop_reliable(B) {
        b.net.receive_reliable(A, &bytes);
    }
    controls(&mut b, &mut a);
    assert!(a.net.pop_reliable(B).is_none());
    let data = a.net.pop_datagram().unwrap();
    assert!(b.net.receive_datagram(Duration::ZERO, A, &data.bytes));
    let receipt = b.net.pop_datagram().unwrap();
    assert!(a.net.receive_datagram(Duration::ZERO, B, &receipt.bytes));
    controls(&mut b, &mut a);
    let held = a.net.pop_reliable(B).unwrap();
    assert_eq!(a.net.route(B), Some(Route::Committed));
    assert_eq!(b.net.route(A), Some(Route::Preparing));
    a.step();
    let marker = a.net.pop_datagram().unwrap();
    assert!(b.net.receive_datagram(Duration::ZERO, A, &marker.bytes));
    assert_eq!(b.step(), Some(Tick(3)));
    assert_eq!(b.game.as_ref().unwrap().local_start(), Some(Tick(4)));
    assert!(b.samples.is_empty());
    assert_eq!(b.step(), Some(Tick(4)));
    assert_eq!(b.samples, [Tick(4)]);
    b.net.receive_reliable(A, &held);
    b.check();
    service(&mut [&mut a, &mut b], 1);
    assert_eq!(a.step(), Some(Tick(4)));
    compare(&[&a, &b], Tick(3), Tick(5));
}

fn controls(from: &mut Node, to: &mut Node) {
    while let Some(bytes) = from.net.pop_reliable(to.id) {
        to.net.receive_reliable(from.id, &bytes);
        to.check();
    }
}

fn direct(from: &mut Node, to: &mut Node) {
    while let Some(packet) = from.net.pop_datagram() {
        if packet.destination == to.id {
            assert!(
                to.net
                    .receive_datagram(Duration::from_secs(1), from.id, &packet.bytes)
            );
        }
    }
}

fn before_notice(policy: Admission) -> (Node, Node, Node, Tick) {
    let mut a = Node::initial(A, &[B], options());
    let mut b = Node::initial(B, &[A], options());
    let mut c = Node::join(C, options());
    for now in 0..4 {
        a.step();
        b.step();
        service(&mut [&mut a, &mut b], now);
    }
    let seed = a.net.prepare(C, policy).unwrap();
    service(&mut [&mut a, &mut b, &mut c], 5);
    c.restore(seed);
    c.step();
    controls(&mut c, &mut a);
    controls(&mut a, &mut c);
    controls(&mut c, &mut a);
    // Bob answers the authority's challenge; no candidate setup or vote.
    assert!(a.net.pop_reliable(B).is_none());
    assert_eq!(b.net.route(C), None);
    while let Some(packet) = a.net.pop_datagram() {
        let n = if packet.destination == C {
            &mut c
        } else {
            &mut b
        };
        assert_eq!(packet.destination, n.id);
        assert!(n.net.receive_datagram(Duration::ZERO, A, &packet.bytes));
    }
    direct(&mut b, &mut a);
    direct(&mut c, &mut a);
    (a, b, c, seed)
}

fn three_with_notice_in_flight(policy: Admission) -> (Node, Node, Node, Tick) {
    let (mut a, mut b, c, seed) = before_notice(policy);
    controls(&mut a, &mut b);
    assert_eq!(a.net.route(C), Some(Route::Committed));
    assert_eq!(c.net.route(A), Some(Route::Preparing));
    (a, b, c, seed)
}

fn deliver(from: &mut Node, to: &mut Node, bytes: &[u8]) {
    to.net.receive_reliable(from.id, bytes);
    to.check();
}

#[test]
fn a_zero_count_stop_and_the_marker_can_cross_in_either_direction() {
    // The marker may arrive on either side of each reliable handoff. Freeze
    // B's simulation until the complete report and commit have crossed.
    for prefix in [0, 2] {
        for position in 0..=5 {
            let (mut a, mut b, _, seed) = before_notice(Admission { prefix, ..POLICY });
            let won = a.net.pop_reliable(B).unwrap();
            assert_eq!(a.net.route(C), Some(Route::Committed));
            a.net.connection_lost(C);
            a.step();
            let stop = a.net.pop_reliable(B).unwrap();
            let end = Tick(9 + u32::from(prefix));
            let mut report = None;
            for boundary in 0..=5 {
                if position == boundary {
                    direct(&mut a, &mut b);
                    if position < 2 {
                        assert_eq!(b.net.network_stats(C).unwrap().received_until, end);
                    }
                }
                match boundary {
                    0 => deliver(&mut a, &mut b, &won),
                    1 => deliver(&mut a, &mut b, &stop),
                    2 => {
                        assert_eq!(b.net.route(C), None);
                        let bytes = b.net.pop_reliable(A).unwrap();
                        // Report(C, serial 3, zero transmitted records), never F.
                        assert_eq!(bytes, [2, 47, 3, 0]);
                        report = Some(bytes);
                    }
                    3 => deliver(&mut b, &mut a, report.as_ref().unwrap()),
                    4 => {
                        let commit = a.net.pop_reliable(B).unwrap();
                        assert_eq!(commit, [3, 47, 3, 0]);
                        deliver(&mut a, &mut b, &commit);
                    }
                    _ => (),
                }
            }
            let updates = b.net.drain_updates().collect::<Vec<_>>();
            let (left, runs) = updates.split_last().unwrap();
            assert!(
                runs.iter()
                    .all(|u| matches!(u.view(), Update::Inputs { client: A, .. }))
            );
            assert_eq!(
                runs.iter()
                    .flat_map(NetworkUpdate::activations)
                    .collect::<Vec<_>>(),
                [(C, Tick(4), Tick(9), end)]
            );
            assert!(matches!(left.view(), Update::Left {client:C, end:e} if e == end));
            b.step_with(updates);
            for now in 11..33 {
                a.step();
                b.step();
                service(&mut [&mut a, &mut b], now);
            }
            compare(&[&a, &b], seed, Tick(18));
            for tick in seed.ticks_until(Tick(18)) {
                let inputs = &b.played[&tick];
                let member = inputs.clients.iter().find(|v| v.client == C);
                assert_eq!(
                    member.map(|v| &v.input),
                    (Tick(9)..end).contains(&tick).then_some(&Press(0))
                );
                let changes = if prefix != 0 && tick == Tick(9) {
                    vec![MembershipChange::Joined(C)]
                } else if prefix != 0 && tick == end {
                    vec![MembershipChange::Left(C)]
                } else {
                    vec![]
                };
                assert_eq!(inputs.membership_changes, changes);
            }
        }
    }
}

#[test]
fn an_unmarked_expiry_consumes_the_zero_count_before_or_after_commit() {
    let policy = Admission {
        lead: 255,
        prefix: 0,
        ..POLICY
    };
    for position in 0..=3 {
        let (mut a, mut b, _, seed) = three_with_notice_in_flight(policy);
        let mut held = a.net.drain_updates().collect::<Vec<_>>();
        let slot = held.pop().unwrap();
        assert!(matches!(
            slot.view(),
            Update::Admitted {
                client: C,
                latest: Tick(4)
            }
        ));
        a.net.connection_lost(C);
        controls(&mut a, &mut b);
        assert_eq!(b.net.route(C), None);

        // Tick 4 was assigned without seeing the queued slot. Apply this
        // assignment before Report is sent, in flight, or after delivery.
        let mut report = None;
        for boundary in 0..=3 {
            if boundary == position {
                a.step_with(held.drain(..));
                if position < 2 {
                    let absent = a.net.pop_reliable(B).unwrap();
                    assert_eq!(absent, [23, 47, 3]);
                    deliver(&mut a, &mut b, &absent);
                }
            }
            match boundary {
                0 => {
                    let bytes = b.net.pop_reliable(A).unwrap();
                    assert_eq!(bytes, [2, 47, 3, 0]);
                    report = Some(bytes);
                }
                1 => deliver(&mut b, &mut a, report.as_ref().unwrap()),
                2 => {
                    let commit = a.net.pop_reliable(B).unwrap();
                    assert_eq!(commit, [3, 47, 3, 0]);
                    deliver(&mut a, &mut b, &commit);
                }
                _ => (),
            }
        }
        if position >= 2 {
            let absent = a.net.pop_reliable(B).unwrap();
            assert_eq!(absent, [23, 47, 3]);
            deliver(&mut a, &mut b, &absent);
        }
        assert_eq!(a.net.drain_updates().count(), 0);
        a.step_with([slot]);
        for now in 11..33 {
            a.step();
            b.step();
            service(&mut [&mut a, &mut b], now);
        }
        compare(&[&a, &b], seed, Tick(18));
        for tick in seed.ticks_until(Tick(18)) {
            assert!(b.played[&tick].membership_changes.is_empty());
            assert_eq!(b.played[&tick].clients.len(), 2);
        }
    }
}

#[test]
fn a_returning_client_can_prepare_while_its_previous_zero_count_is_unresolved() {
    let (mut a, mut b, _, seed) = three_with_notice_in_flight(POLICY);
    a.net.connection_lost(C);
    let mut returning = Node::join(C, options());
    let snapshot = a.net.prepare(C, Admission { lead: 10, ..POLICY }).unwrap();
    controls(&mut a, &mut returning);
    returning.restore(snapshot);
    returning.step();
    controls(&mut returning, &mut a);
    // Complete the previous recovery before either machine has a marker.
    controls(&mut a, &mut b);
    controls(&mut b, &mut a);
    controls(&mut a, &mut b);
    assert_eq!(a.net.route(C), Some(Route::Preparing));
    assert_eq!(b.net.route(C), None);
    a.step();

    // Preparation never opens a route at B. A delayed old marker must not
    // reopen the departed receiver.
    controls(&mut a, &mut returning);
    controls(&mut a, &mut b);
    assert_eq!(b.net.route(C), None);
    direct(&mut a, &mut b);
    assert_eq!(b.net.route(C), None);
    for now in 11..49 {
        service(&mut [&mut a, &mut b, &mut returning], now);
        a.step();
        b.step();
        for _ in 0..3 {
            returning.step();
            if !returning.game.as_ref().unwrap().catching_up() {
                break;
            }
        }
    }
    compare(&[&a, &b, &returning], seed.max(snapshot), Tick(29));
    assert_eq!(
        returning.played[&Tick(9)].membership_changes,
        [MembershipChange::Joined(C)]
    );
    assert_eq!(
        returning.played[&Tick(11)].membership_changes,
        [MembershipChange::Left(C)]
    );
    let start = returning.samples[0];
    assert!(start > Tick(11));
    assert_eq!(
        returning.played[&start].membership_changes,
        [MembershipChange::Joined(C)]
    );
}

#[test]
fn a_zero_count_cannot_override_a_real_input_or_an_existing_resolution() {
    let policy = Admission {
        lead: 0,
        prefix: 0,
        ..POLICY
    };
    let (mut a, mut b, mut c, _) = three_with_notice_in_flight(policy);
    controls(&mut a, &mut c);
    a.step();
    service(&mut [&mut a, &mut b, &mut c], 8);
    c.step();
    c.step();
    assert!(c.net.set_shortcut(B, true));
    direct(&mut c, &mut b);
    assert_eq!(b.net.network_stats(C).unwrap().received_until, Tick(5));
    // Forge a Stop without an origin after B accepted a real input at 4.
    b.net.receive_reliable(A, &[0, 47, 3, 0, 2, 0, 0]);
    assert_eq!(
        b.net.pop_event().unwrap_err(),
        SessionFailure::InvalidControl(A)
    );

    for contradiction in [
        &[23, 47, 3][..],        // Absent after the marker
        &[3, 47, 3, 11],         // Commit using absolute F instead of zero
        &[1, 47, 3, 0, 2, 2, 1], // Data for a zero-count stream
    ] {
        let (mut a, mut b, _, _) = three_with_notice_in_flight(POLICY);
        a.net.connection_lost(C);
        a.step();
        direct(&mut a, &mut b);
        controls(&mut a, &mut b);
        assert_eq!(b.net.pop_reliable(A).unwrap(), [2, 47, 3, 0]);
        b.net.receive_reliable(A, contradiction);
        assert_eq!(
            b.net.pop_event().unwrap_err(),
            SessionFailure::InvalidControl(A)
        );
    }
}

#[test]
fn sole_donor_must_repair_a_loss_before_its_own_announcement() {
    let (mut a, mut b, mut c, seed) = three_with_notice_in_flight(POLICY);
    controls(&mut a, &mut c);
    assert!(b.net.set_shortcut(C, true));
    // No simulation has consumed the admission. B now sends its last press
    // only to C; no marker, new sample from C, or repair from A is possible.
    b.step();
    let mut donated = false;
    while let Some(packet) = b.net.pop_datagram() {
        if packet.destination == C {
            donated |= c
                .net
                .receive_datagram(Duration::from_secs(1), B, &packet.bytes);
        }
    }
    assert!(donated);
    assert_eq!(a.net.network_stats(B).unwrap().received_until, Tick(4));
    a.net.connection_lost(B);
    service(&mut [&mut a, &mut c], 10);
    for now in 11..33 {
        a.step();
        c.step();
        service(&mut [&mut a, &mut c], now);
    }
    assert_eq!(
        a.played[&Tick(4)].clients[0],
        ClientInput {
            client: B,
            input: Press(5)
        }
    );
    assert_eq!(
        a.played[&Tick(5)].membership_changes,
        [MembershipChange::Left(B)]
    );
    compare(&[&a, &c], seed, Tick(19));
}

#[test]
fn stop_and_repairs_can_overtake_a_marker_without_confirming_it() {
    let (mut a, mut b, mut c, _) = three_with_notice_in_flight(Admission {
        lead: 0,
        prefix: 0,
        ..POLICY
    });
    controls(&mut a, &mut c);
    // B's prediction of the authority input is exactly right. It must still
    // replay tick 4 because it predicted no decision at that tick.
    b.step();
    let game = a.game.as_mut().unwrap();
    let turn = game
        .advance_tick(a.net.drain_updates(), Press::default)
        .unwrap();
    a.net.apply(turn.assignments.unwrap());
    let mut held = None;
    while let Some(packet) = a.net.pop_datagram() {
        if packet.destination == B {
            held = Some(packet.bytes);
        } else {
            assert!(
                c.net
                    .receive_datagram(Duration::from_secs(1), A, &packet.bytes)
            );
        }
    }
    c.step();
    c.step();
    assert_eq!(c.samples, [Tick(4)]);
    direct(&mut c, &mut a);
    assert_eq!(a.net.network_stats(C).unwrap().received_until, Tick(5));
    a.net.connection_lost(C);
    controls(&mut a, &mut b);
    controls(&mut b, &mut a);
    controls(&mut a, &mut b);
    assert_eq!(b.net.route(C), None);
    assert_eq!(b.net.drain_updates().count(), 0);
    b.step();
    assert_eq!(b.game.as_ref().unwrap().confirmed_until(), Tick(4));

    assert!(
        b.net
            .receive_datagram(Duration::from_secs(2), A, &held.unwrap())
    );
    assert_eq!(b.step(), Some(Tick(4)));
    assert_eq!(
        b.played[&Tick(4)].membership_changes,
        [MembershipChange::Joined(C)]
    );
    assert_eq!(
        b.played[&Tick(4)].clients[1],
        ClientInput {
            client: C,
            input: Press(5)
        }
    );
    assert_eq!(
        b.played[&Tick(5)].membership_changes,
        [MembershipChange::Left(C)]
    );
}

#[test]
fn a_seed_after_the_decision_still_joins_at_the_pending_start() {
    let (mut a, mut b) = solo_offer(POLICY);
    service(&mut [&mut a, &mut b], 1);
    service(&mut [&mut a, &mut b], 2);
    a.step();
    service(&mut [&mut a, &mut b], 3);
    b.step();
    b.step();
    assert_eq!(b.game.as_ref().unwrap().local_start(), Some(Tick(9)));
    let mut c = Node::join(C, options());
    let seed = a.net.prepare(C, POLICY).unwrap();
    assert_eq!(seed, Tick(5));
    service(&mut [&mut a, &mut b, &mut c], 4);
    c.restore(seed);
    for now in 5..40 {
        service(&mut [&mut a, &mut b, &mut c], now);
        a.step();
        b.step();
        c.step();
    }
    assert_eq!(
        c.played[&Tick(9)].membership_changes,
        [MembershipChange::Joined(B)]
    );
    assert_eq!(c.played[&Tick(11)].clients[0].input, Press(10));
    compare(&[&a, &b, &c], seed, Tick(32));
}

#[test]
fn lockstep_samples_at_entry_even_on_a_stall_and_honors_the_fixed_prefix() {
    for target in [0, 5] {
        let opts = Options {
            max_prediction: 0,
            ..options()
        };
        let mut a = Node::initial(A, &[], opts);
        let mut b = Node::join(B, opts);
        let seed = a
            .net
            .prepare(
                B,
                Admission {
                    lead: 1,
                    prefix: 3,
                    ..POLICY
                },
            )
            .unwrap();
        service(&mut [&mut a, &mut b], 0);
        b.restore(seed);
        b.game
            .as_mut()
            .unwrap()
            .set_target_input_delay(target)
            .unwrap();
        b.step();
        a.step();
        service(&mut [&mut a, &mut b], 1);
        service(&mut [&mut a, &mut b], 2);
        a.step();
        service(&mut [&mut a, &mut b], 3);
        assert_eq!(b.step(), Some(Tick(0)));
        assert_eq!(b.step(), Some(Tick(1)));
        assert!(b.samples.is_empty());
        assert!(b.step().is_none());
        assert!(b.step().is_none());
        assert_eq!(b.samples, [Tick(2)]);
        let r = b.game.as_ref().unwrap();
        assert_eq!(r.effective_input_delay(), target.max(3));
        let assigned = Tick(2 + target.max(3));
        for t in Tick(2).ticks_until(assigned) {
            assert_eq!(r.local_input(t), Some(&Press(0)));
        }
        assert_eq!(r.local_input(assigned), Some(&Press(3)));
        direct(&mut b, &mut a);
        for _ in 2..=assigned.0 {
            assert!(a.step().is_some());
        }
        assert_eq!(a.played[&assigned].clients[0].input, Press(3));
    }
}

#[test]
fn a_skipped_authority_sample_leaves_the_slot_for_the_next_assignment() {
    let mut a = Node::initial(A, &[], options());
    let mut b = Node::join(B, options());
    a.game.as_mut().unwrap().set_target_input_delay(1).unwrap();
    a.step();
    let seed = a.net.prepare(B, POLICY).unwrap();
    service(&mut [&mut a, &mut b], 0);
    b.restore(seed);
    b.step();
    service(&mut [&mut a, &mut b], 1);
    service(&mut [&mut a, &mut b], 2);
    assert_eq!(a.net.route(B), Some(Route::Committed));
    let r = a.game.as_mut().unwrap();
    r.set_target_input_delay(0).unwrap();
    let skip = r
        .advance_tick(a.net.drain_updates(), Press::default)
        .unwrap();
    assert!(skip.assignments.is_none());
    assert_eq!(r.effective_input_delay(), 0);
    assert_eq!(skip.batch.unwrap().steps[0].snapshot_tick, Tick(2));
    r.submit_checksum(Tick(2), u128::from(A.0) ^ 2);
    a.net.apply(r.take_progress().unwrap().unwrap());
    a.step();
    direct(&mut a, &mut b);
    let updates = b.net.drain_updates().collect::<Vec<_>>();
    assert_eq!(
        updates
            .iter()
            .flat_map(NetworkUpdate::activations)
            .collect::<Vec<_>>(),
        [(B, Tick(2), Tick(7), Tick(9))]
    );
}

#[test]
fn exactly_510_inputs_survive_promotion_with_no_further_receipts() {
    let opts = Options {
        max_prediction: 127,
        ..options()
    };
    let mut a = Node::initial(A, &[], opts);
    let mut b = Node::join(B, opts);
    let seed = a
        .net
        .prepare(
            B,
            Admission {
                lead: 128,
                prefix: 127,
                ..POLICY
            },
        )
        .unwrap();
    service(&mut [&mut a, &mut b], 0);
    b.restore(seed);
    b.step();
    a.step();
    service(&mut [&mut a, &mut b], 1);
    service(&mut [&mut a, &mut b], 2);
    assert_eq!(a.net.route(B), Some(Route::Committed));
    a.game
        .as_mut()
        .unwrap()
        .set_target_input_delay(127)
        .unwrap();
    for _ in 0..383 {
        a.step();
    }
    assert_eq!(a.game.as_ref().unwrap().next_tick(), Tick(383));
    assert_eq!(a.net.network_stats(B).unwrap().unacked_inputs, 510);
    assert!(a.step().is_none());
    a.check();
    direct(&mut a, &mut b);
    assert_eq!(b.net.network_stats(A).unwrap().received_until, Tick(511));
    direct(&mut b, &mut a);
    assert_eq!(a.net.network_stats(B).unwrap().unacked_inputs, 0);
}

#[test]
fn rejected_offers_and_a_replay_mismatch_are_local_to_the_transfer() {
    let mut a = Node::initial(A, &[], options());
    assert_eq!(
        a.net.prepare(
            B,
            Admission {
                lead: 129,
                prefix: 127,
                ..POLICY
            }
        ),
        Err(PrepareError::InvalidTiming)
    );
    assert_eq!(
        a.net.prepare(
            B,
            Admission {
                prefix: 128,
                ..POLICY
            }
        ),
        Err(PrepareError::InvalidTiming)
    );
    let mut b = Node::join(B, options());
    assert_eq!(b.net.prepare(C, POLICY), Err(PrepareError::Unavailable));
    let seed = a.net.prepare(B, POLICY).unwrap();
    for _ in 0..5 {
        a.step();
    }
    controls(&mut a, &mut b);
    assert_eq!(b.net.drain_updates().count(), 0);
    b.restore(seed);
    let game = b.game.as_mut().unwrap();
    let turn = game
        .advance_tick(b.net.drain_updates(), || unreachable!())
        .unwrap();
    let snapshot = turn.batch.unwrap().steps[0].snapshot_tick;
    game.submit_checksum(snapshot, 0);
    b.net.apply(game.take_progress().unwrap().unwrap());
    assert_eq!(
        b.net.pop_event().unwrap_err(),
        SessionFailure::ReplayMismatch(Tick(1))
    );
    a.net.connection_lost(B);
    a.step();
    a.check();
    assert_eq!(a.game.as_ref().unwrap().confirmed_until(), Tick(6));
}

#[test]
fn history_can_cross_the_last_direct_packet_without_premature_ack() {
    let (mut a, mut b) = solo_offer(POLICY);
    for _ in 0..4 {
        a.step();
    }
    controls(&mut b, &mut a);
    // The whole ordered grant can still be in flight when the first
    // datagram arrives. No source has a basis yet. Reject it, then retry
    // from the same position once the ordered bytes arrive.
    let mut history = Vec::new();
    while let Some(bytes) = a.net.pop_reliable(B) {
        history.push(bytes);
    }
    let live = a.net.pop_datagram().unwrap();
    assert_eq!(live.destination, B);
    assert!(!b.net.receive_datagram(Duration::ZERO, A, &live.bytes));
    assert!(b.net.pop_datagram().is_none());
    for bytes in history {
        deliver(&mut a, &mut b, &bytes);
    }
    assert!(b.net.pop_datagram().is_none());
    a.net.handle_timeout(Duration::from_secs(1));
    let retry = a.net.pop_datagram().unwrap();
    assert_eq!(retry.bytes, live.bytes);
    assert!(
        b.net
            .receive_datagram(Duration::from_secs(1), A, &retry.bytes)
    );
    let receipt = b.net.pop_datagram().unwrap();
    assert_eq!(receipt.destination, A);
    assert!(
        a.net
            .receive_datagram(Duration::from_secs(1), B, &receipt.bytes)
    );
    // A valid live ACK is not proof of completed replay.
    assert!(a.net.pop_reliable(B).is_none());
    assert_eq!(a.net.route(B), Some(Route::Preparing));
    for _ in 0..9 {
        b.step();
    }
    assert_eq!(b.game.as_ref().unwrap().next_tick(), Tick(7));
    assert_eq!(b.played[&Tick(6)].clients[0].input, Press(7));
    assert!(!b.played.contains_key(&Tick(7)));
    controls(&mut b, &mut a);
    controls(&mut a, &mut b);
    assert_eq!(a.net.route(B), Some(Route::Committed));
    b.step();
    assert_eq!(b.played[&Tick(7)].clients[0].input, Press(8));
}

#[test]
fn frozen_setup_or_release_cannot_accumulate_churn_or_delay_a_kick() {
    for freeze_writer in [false, true] {
        let opts = Options {
            joining: Some(JoinLimits {
                clients: 3,
                ticks: 256,
                bytes: 20000,
            }),
            ..options()
        };
        let mut a = Node::initial(A, &[B], opts);
        let mut b = Node::initial(B, &[A], opts);
        let mut issued = 0;
        for i in 0..80 {
            a.step();
            b.step();
            direct(&mut a, &mut b);
            direct(&mut b, &mut a);
            let id = ClientId(1000 + i);
            let mut c = Node::join(id, opts);
            let seed = a.net.prepare(id, POLICY).unwrap();
            controls(&mut a, &mut c);
            c.restore(seed);
            c.step();
            controls(&mut c, &mut a);
            controls(&mut a, &mut c);
            if c.net.route(B).is_some() {
                issued += 1;
            }
            // Let the learner finish setup, then stop before it can reply
            // to the datagram pass. No control debt may queue at B.
            controls(&mut c, &mut a);
            assert!(a.net.pop_reliable(id).is_none());
            assert_eq!(b.net.route(id), None);
            assert!(a.net.cancel(id));
            assert!(a.net.pop_reliable(id).is_some());
            if !freeze_writer {
                assert!(a.net.pop_reliable(B).is_none());
            }
            a.check();
            b.check();
        }
        // The 80 offers created no incumbent queue or per-voter debt.
        assert_eq!(issued, 80);
        assert_eq!(a.game.as_ref().unwrap().next_tick(), Tick(80));
        assert_eq!(b.game.as_ref().unwrap().next_tick(), Tick(80));
        assert_eq!(b.net.routes().collect::<Vec<_>>(), [(A, Route::Playing)]);
        a.net.kick(B).unwrap();
        b.net.receive_reliable(A, &a.net.pop_reliable(B).unwrap());
        assert!(matches!(b.net.pop_event(), Ok(Some(Event::Kicked))));
    }
}

// The game treats leading 99 as another spelling of 1. Re-serializing a
// decoded input would therefore change the following XOR delta's meaning.
#[derive(Clone, Debug, PartialEq, Default, Serialize)]
struct Large(Vec<u8>);

impl<'de> Deserialize<'de> for Large {
    fn deserialize<T: serde::Deserializer<'de>>(deserializer: T) -> Result<Self, T::Error> {
        let mut bytes = Vec::<u8>::deserialize(deserializer)?;
        if let Some(first) = bytes.first_mut()
            && *first == 99
        {
            *first = 1;
        }
        Ok(Self(bytes))
    }
}

impl Input for Large {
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

#[test]
fn a_large_noncanonical_basis_is_chunked_without_reencoding() {
    for budget in [64_000, 1_000_000] {
        let opts = Options {
            joining: Some(JoinLimits {
                clients: 2,
                ticks: 20,
                bytes: budget,
            }),
            ..Options::default()
        };
        let (mut r, mut a) = Rollback::online(A, A, [], opts).unwrap();
        let mut b = Network::<Large>::join(B, A, opts).unwrap();
        for value in [99, 2, 3] {
            let turn = r
                .advance_tick([], || {
                    let mut bytes = vec![0; 100_000];
                    bytes[0] = value;
                    Large(bytes)
                })
                .unwrap();
            a.apply(turn.assignments.unwrap());
            a.apply(r.take_progress().unwrap().unwrap());
            if value == 99 {
                let offer = a.prepare(B, POLICY);
                if budget < 100_000 {
                    assert_eq!(offer, Err(PrepareError::HistoryUnavailable));
                } else {
                    assert_eq!(offer, Ok(Tick(1)));
                }
            }
        }
        assert_eq!(r.confirmed_until(), Tick(3));
        assert!(a.pop_event().unwrap().is_none());
        let mut transferred = 0;
        while let Some(bytes) = a.pop_reliable(B) {
            assert!(bytes.len() <= 65535);
            transferred += bytes.len();
            b.receive_reliable(A, &bytes);
        }
        if budget < 100_000 {
            assert_eq!(transferred, 0);
            continue;
        }
        assert!(transferred > 100_000);
        let mut replay = b.start_replay(Tick(1)).unwrap();
        let turn = replay
            .advance_tick(b.drain_updates(), || unreachable!())
            .unwrap();
        let step = &turn.batch.unwrap().steps[0];
        assert_eq!(step.snapshot_tick, Tick(2));
        let mut expected = vec![0; 100_000];
        expected[0] = 2;
        assert_eq!(step.inputs.clients[0].input, Large(expected));
    }
}
