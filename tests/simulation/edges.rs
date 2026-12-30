use super::{
    Transport,
    mesh::Mesh,
    model::Controls,
    scenario::{IDS, Scenario},
    simulate,
    wire::{Kind, Section, inspect},
};
use ggrsx::{
    AdvanceError, ClientId, Input, NetworkUpdate, Options, Rollback, SessionFailure, Tick, Update,
};
use serde::{Deserialize, Serialize};
use std::time::Duration;

#[test]
fn mixed_lockstep_recovers_after_filling_more_than_a_packet() {
    let mut settings = Scenario::seeded(12, 2);
    settings.players[0].delay = 127;
    settings.players[0].prediction = 127;
    settings.players[1].delay = 0;
    settings.players[1].prediction = 0;
    settings.start_ms = 0;
    settings.limit = 64;
    let result = simulate(settings).0;
    assert!(result.backlog >= 128 && result.retries > 0 && result.split_packets > 0);
}

#[test]
fn maximum_distance_rollback_after_a_partition() {
    let mut settings = Scenario::fixed(2, 127);
    settings.heal_ms = 3000;
    settings.loss_percent = 100;
    settings.interval = 1;
    let result = simulate(settings).0;
    assert_eq!(result.prediction, 127);
    assert_eq!(result.rollback, 127);
    assert_eq!(result.backlog, 128);
    assert_eq!(result.departures, 0);
}

#[test]
fn a_held_successor_preserves_its_own_receipt() {
    // A delay fill splits across several packets. Send a new copy of
    // the second packet, then an old copy with an obsolete receipt.
    let mut settings = Scenario::fixed(2, 0);
    settings.players[1].delay = 127;
    let mut mesh = Mesh::new(settings);
    let first = mesh.turn(0).remove(0);
    let original = mesh.turn(1);
    mesh.receive(&first);
    mesh.turn(1);
    let sent = mesh.turn(1);
    let Some((start, end, 0)) = original[1].run(1) else {
        panic!("expected second range")
    };
    assert!(start > 0 && end <= 128);
    let newer = sent
        .iter()
        .find(|packet| packet.run(1) == Some((start, end, 1)))
        .unwrap();
    mesh.receive(newer);
    mesh.receive(&original[1]);
    assert_eq!(mesh.nodes[0].incoming[1].ack, 0);
    assert_eq!(mesh.nodes[0].incoming[1].until, 0);
    mesh.receive(&original[0]);
    assert_eq!(mesh.nodes[0].incoming[1].ack, 1);
    assert_eq!(mesh.nodes[0].incoming[1].until, end);
    Transport::default().heal(&mut mesh);
}

#[test]
fn a_full_window_can_be_sent_again_without_an_ack_gate() {
    let mut settings = Scenario::fixed(2, 127);
    for player in &mut settings.players {
        player.delay = 127;
    }
    let mut mesh = Mesh::new(settings);
    // B gets no A inputs. Its last legal submission supplies A with 255.
    for _ in 0..128 {
        for packet in mesh.turn(1) {
            mesh.receive(&packet);
        }
    }
    assert_eq!(mesh.nodes[0].incoming[1].until, 255);
    for _ in 0..383 {
        mesh.turn(0);
    }
    assert_eq!(mesh.nodes[0].game.completed, 382);
    assert_eq!(mesh.nodes[0].game.assigned(), 510);
    assert_eq!(
        mesh.nodes[0]
            .net
            .network_stats(IDS[1])
            .unwrap()
            .unacked_inputs,
        510
    );
    assert!(mesh.nodes[0].game.rollback.waiting_for_input(IDS[1]));
    mesh.timer(0);
    let retry = mesh.packets(0);
    let mut next = 0;
    for packet in retry {
        if let Some((start, end, _)) = packet.run(0) {
            assert_eq!(start, next);
            next = end;
        }
        mesh.receive(&packet);
    }
    assert_eq!(next, 510);
    assert_eq!(mesh.nodes[1].incoming[0].until, 510);
    assert_eq!(mesh.nodes[1].incoming[0].ack, 255);
    Transport::default().heal(&mut mesh);
}

#[derive(Default, Clone, Debug, PartialEq, Serialize, Deserialize)]
struct Payload(Vec<u8>);

impl Input for Payload {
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
fn the_largest_record_survives_retry_and_reliable_forwarding() {
    let options = Options {
        target_bytes: 64,
        max_bytes: 65535,
        ..Options::default()
    };
    let [a, b, _, _] = IDS;
    let c = ClientId(u64::MAX);
    let (_, mut host) = Rollback::<Payload>::online(a, a, [b, c], options).unwrap();
    let (_, mut donor) = Rollback::<Payload>::online(b, a, [a, c], options).unwrap();
    let (mut rollback, mut sender) = Rollback::online(c, a, [a, b], options).unwrap();
    // At tick zero reserve one byte for the start, ten apiece for the
    // generation and serial, five for ACK and three for tags and count.
    // The vector and record lengths use three bytes each, the runs four.
    let sample = Payload(vec![0x55; 65535 - 29 - 10]);
    assert!(sender.set_shortcut(b, true));
    let issued = rollback.advance_tick([], || sample.clone()).unwrap();
    sender.apply(issued.assignments.unwrap());
    let mut original = None;
    while let Some(packet) = sender.pop_datagram() {
        assert!(packet.bytes.len() <= options.max_bytes);
        if packet.destination == b {
            donor.receive_datagram(Duration::ZERO, c, &packet.bytes);
        } else {
            original = Some(packet.bytes);
        }
    }
    let lost = original.unwrap();
    let runs = inspect(&lost, 3);
    let [
        Section::Run {
            kind: Kind::Primary(0),
            frames,
            ..
        },
    ] = runs.as_slice()
    else {
        panic!("missing original upload");
    };
    assert_eq!(frames.len(), 65535 - 29);
    sender.handle_timeout(Duration::ZERO);
    let mut retried = false;
    while let Some(packet) = sender.pop_datagram() {
        if packet.destination == b {
            assert!(matches!(
                inspect(&packet.bytes, 3).as_slice(),
                [Section::ShortcutTiming]
            ));
            continue;
        }
        assert_eq!(packet.destination, a);
        retried |= packet.bytes == lost;
    }
    assert!(retried);
    assert_eq!(donor.network_stats(c).unwrap().received_until, Tick(1));
    while let Some(packet) = donor.pop_datagram() {
        assert_eq!(packet.destination, a);
        host.receive_datagram(Duration::from_millis(1), b, &packet.bytes);
    }
    assert_eq!(host.network_stats(c).unwrap().received_until, Tick(0));
    host.connection_lost(c);
    donor.receive_reliable(a, &host.pop_reliable(b).unwrap());
    let data = donor.pop_reliable(a).unwrap();
    assert_eq!(&data[13..], *frames);
    host.receive_reliable(b, &data);
    host.receive_reliable(b, &donor.pop_reliable(a).unwrap());
    let updates: Vec<_> = host.drain_updates().collect();
    assert!(
        matches!(&updates.iter().map(NetworkUpdate::view).collect::<Vec<_>>()[..], [Update::Inputs {client,start:Tick(0),values},Update::Left {client:lost,end:Tick(1)}]
        if *client == c && *lost == c && *values == std::slice::from_ref(&sample))
    );

    let (mut failed, _) = Rollback::online(c, a, [a, b], options).unwrap();
    failed.set_target_input_delay(3).unwrap();
    let mut over = sample;
    over.0.push(0x55);
    let expected = AdvanceError::SessionFailed(SessionFailure::InputTooLarge);
    assert_eq!(failed.advance_tick([], || over).unwrap_err(), expected);
    assert_eq!(failed.local_input(Tick::ZERO), None);
    assert_eq!(failed.next_tick(), Tick::ZERO);
    assert_eq!(
        failed.advance_tick([], || unreachable!()).unwrap_err(),
        expected
    );
}

#[test]
fn timer_releases_a_held_receipt_only_after_decoding() {
    let [a, b, _, _] = IDS;
    let options = Options {
        target_bytes: 64,
        ..Options::default()
    };
    let (mut ra, mut na) = Rollback::<Payload>::online(a, a, [b], options).unwrap();
    let (mut rb, mut nb) = Rollback::<Payload>::online(b, a, [a], options).unwrap();
    let sample = Payload(vec![0; 4 * 1024 * 1024 + 1]);
    let first = rb.advance_tick([], || sample.clone()).unwrap();
    nb.apply(first.assignments.unwrap());
    let gap = nb.pop_datagram().unwrap();
    nb.apply(rb.take_progress().unwrap().unwrap());
    na.apply(
        ra.advance_tick([], Payload::default)
            .unwrap()
            .assignments
            .unwrap(),
    );
    nb.receive_datagram(Duration::ZERO, a, &na.pop_datagram().unwrap().bytes);
    let next = rb
        .advance_tick(nb.drain_updates(), || sample.clone())
        .unwrap();
    nb.apply(next.assignments.unwrap());
    let mut held = false;
    while let Some(packet) = nb.pop_datagram() {
        if inspect(&packet.bytes, 2).iter().any(|s| {
            matches!(
                s,
                Section::Run {
                    kind: Kind::Primary(1),
                    start: 1,
                    ..
                }
            )
        }) {
            na.receive_datagram(Duration::ZERO, b, &packet.bytes);
            held = true;
        }
    }
    assert!(held);
    assert_eq!(na.network_stats(b).unwrap().acked_until, Tick(0));
    na.receive_datagram(Duration::ZERO, b, &gap.bytes);
    let stats = na.network_stats(b).unwrap();
    assert_eq!(
        (stats.received_until, stats.acked_until),
        (Tick(1), Tick(0))
    );
    let due = na.next_timeout().unwrap();
    na.handle_timeout(due);
    let stats = na.network_stats(b).unwrap();
    assert_eq!(
        (stats.received_until, stats.acked_until),
        (Tick(2), Tick(1))
    );
    let mut values = Vec::new();
    for update in na.drain_updates() {
        let Update::Inputs { values: run, .. } = update.view() else {
            panic!()
        };
        values.extend_from_slice(run);
    }
    assert_eq!(values, [sample.clone(), sample]);
}

#[test]
fn a_malformed_suffix_cannot_ack_or_poison_the_valid_retry() {
    let [a, b, _, _] = IDS;
    let options = Options::default();
    let (mut ra, mut na) = Rollback::<Controls>::online(a, a, [b], options).unwrap();
    let (mut rb, mut nb) = Rollback::<Controls>::online(b, a, [a], options).unwrap();
    na.apply(
        ra.advance_tick([], Controls::default)
            .unwrap()
            .assignments
            .unwrap(),
    );
    nb.receive_datagram(Duration::ZERO, a, &na.pop_datagram().unwrap().bytes);
    rb.set_target_input_delay(4).unwrap();
    let issued = rb
        .advance_tick(nb.drain_updates(), Controls::default)
        .unwrap();
    nb.apply(issued.assignments.unwrap());
    let valid = std::iter::from_fn(|| nb.pop_datagram())
        .find(|p| {
            inspect(&p.bytes, 2).iter().any(|s| {
                matches!(
                    s,
                    Section::Run {
                        kind: Kind::Primary(1),
                        start: 0,
                        ..
                    }
                )
            })
        })
        .unwrap();
    let mut broken = valid.bytes.clone();
    broken.pop();
    assert!(!na.receive_datagram(Duration::ZERO, b, &broken));
    let before = na.network_stats(b).unwrap();
    assert_eq!(
        (
            before.last_received,
            before.received_until,
            before.acked_until
        ),
        (None, Tick(0), Tick(0))
    );
    assert!(na.drain_updates().next().is_none());
    assert!(na.receive_datagram(Duration::ZERO, b, &valid.bytes));
    let after = na.network_stats(b).unwrap();
    assert_eq!(
        (after.received_until, after.acked_until),
        (Tick(5), Tick(1))
    );
}

#[test]
fn correction_only_retry_incorporates_every_run_before_one_decision() {
    let mut settings = Scenario::fixed(3, 8);
    settings.interval = 1;
    settings.players[0].replay = 12;
    settings.players[0].verify = true;
    let mut mesh = Mesh::new(settings);
    for _ in 0..9 {
        mesh.turn(0);
    }
    assert_eq!(mesh.nodes[0].game.sampled, 9);
    assert_eq!(mesh.nodes[0].game.completed, 8);
    for _ in 0..4 {
        for packet in mesh.turn(1) {
            if packet.dest == 0 {
                mesh.receive(&packet);
            }
        }
    }
    mesh.issue(0);
    assert!(mesh.nodes[0].game.work.is_some());
    assert!(mesh.nodes[0].game.outbox.is_empty());
    assert_eq!(mesh.nodes[0].game.rollback.next_tick(), Tick(8));
    assert_eq!(mesh.coverage.corrections_only, 1);
    assert_eq!(mesh.coverage.rollback, 8);
    assert_eq!(mesh.coverage.coalesced, 1);
    // Another batch of facts arrives before this correction finishes.
    for packet in mesh.turn(2) {
        if packet.dest == 0 {
            mesh.receive(&packet);
        }
    }
    mesh.finish(0);
    assert_eq!(mesh.nodes[0].game.settled, 0);
    assert!(mesh.nodes[0].game.outbox.is_empty());
    assert_eq!(mesh.coverage.invalidated, 1);
    mesh.turn(0);
    assert_eq!(mesh.nodes[0].game.sampled, 9);
    assert_eq!(mesh.nodes[0].game.completed, 9);
    assert_eq!(mesh.nodes[0].game.settled, 1);
    Transport::default().heal(&mut mesh);
}

#[test]
fn a_reduction_can_consume_a_sample_on_the_first_stall() {
    let mut settings = Scenario::fixed(2, 1);
    settings.players[0].delay = 3;
    let mut mesh = Mesh::new(settings);
    let script = &mut mesh.reference.scripts[0];
    script.samples[1].controls = Controls {
        held: true,
        ..Default::default()
    };
    for sample in &mut script.samples[1..] {
        sample.target = 0;
    }
    script.plan();
    mesh.turn(0);
    assert_eq!(mesh.nodes[0].assigned, 4);
    for _ in 0..4 {
        mesh.turn(0);
        assert_eq!(mesh.nodes[0].game.completed, 1);
        assert_eq!(mesh.nodes[0].game.sampled, 2);
        assert_eq!(mesh.nodes[0].assigned, 4);
        assert_eq!(mesh.nodes[0].game.rollback.effective_input_delay(), 2);
    }
    assert_eq!(mesh.coverage.skips, 1);
    Transport::default().heal(&mut mesh);
    assert!(mesh.coverage.protected > 0);
    assert!(mesh.nodes[1].game.shots.contains(&(IDS[0], 2)));
}
