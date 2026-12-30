//! Focused transitions which don't need seats, real clocks, or a transport.
use super::*;
use crate::{
    JoinLimits, Rollback,
    tests::{A, B, Byte},
};

const C: ClientId = ClientId(999);
const POLICY: Admission = Admission {
    lead: 8,
    prefix: 3,
    max_lag: 30,
};

fn options() -> Options {
    Options {
        joining: Some(JoinLimits {
            clients: 4,
            ticks: 1000,
            bytes: 1_000_000,
        }),
        ..Options::default()
    }
}

fn node(id: ClientId, others: &[ClientId]) -> Network<Byte> {
    Rollback::online(id, A, others.iter().copied(), options())
        .unwrap()
        .1
}

fn deliver(from: &mut Network<Byte>, to: &mut Network<Byte>, ms: u64) -> bool {
    let p = from.pop_datagram().unwrap();
    assert_eq!(p.destination, to.local);
    to.receive_datagram(Duration::from_millis(ms), from.local, &p.bytes)
}

#[test]
fn probes_measure_a_pair_through_the_authority_without_a_guest_transport() {
    let mut a = node(A, &[B, C]);
    let mut b = node(B, &[A, C]);
    let mut c = node(C, &[A, B]);
    b.peers
        .get_mut(&C)
        .unwrap()
        .probes
        .push_back((Duration::ZERO, Tick::ZERO));
    b.send_timing(
        C,
        Header::Ping {
            sent: Duration::ZERO,
            tick: Tick::ZERO,
        },
    );
    assert!(deliver(&mut b, &mut a, 40));
    assert!(deliver(&mut a, &mut c, 80));
    assert!(deliver(&mut c, &mut a, 120));
    assert!(deliver(&mut a, &mut b, 160));
    assert_eq!(
        b.network_stats(C).unwrap().round_trip,
        Some(Duration::from_millis(160))
    );
    assert_eq!(b.network_stats(A).unwrap().round_trip, None);
}

#[test]
fn shortcut_timing_is_matched_and_never_counts_as_contact_or_pacing() {
    let mut b = node(B, &[A, C]);
    let mut c = node(C, &[A, B]);
    assert!(b.set_shortcut(C, true));
    let ms = Duration::from_millis;
    b.handle_timeout(ms(0));
    let request = std::iter::from_fn(|| b.pop_datagram())
        .find(|packet| packet.destination == C)
        .unwrap();
    assert!(!c.receive_datagram(ms(2), B, &request.bytes));
    assert!(c.pop_datagram().is_none());

    assert!(c.set_shortcut(B, true));
    assert!(!c.receive_datagram(ms(3), B, &request.bytes));
    let reply = c.pop_datagram().unwrap();
    assert_eq!(reply.destination, B);
    assert_eq!(c.network_stats(B).unwrap().last_received, None);
    let mut malformed = reply.bytes.clone();
    malformed.push(0);
    assert!(!b.receive_datagram(ms(4), C, &malformed));
    assert!(!b.receive_datagram(ms(5), A, &reply.bytes));
    assert_eq!(b.network_stats(C).unwrap().shortcut_round_trip, None);

    assert!(!b.receive_datagram(ms(6), C, &reply.bytes));
    assert!(!b.receive_datagram(ms(100), C, &reply.bytes));
    let stats = b.network_stats(C).unwrap();
    assert_eq!(stats.shortcut_round_trip, Some(ms(6)));
    assert_eq!(stats.round_trip, None);
    assert_eq!(stats.last_received, None);
    assert_eq!(b.tick_advantage(), 0.0);

    b.handle_timeout(ms(2005));
    assert_eq!(b.network_stats(C).unwrap().shortcut_round_trip, Some(ms(6)));
    b.handle_timeout(ms(2006));
    assert_eq!(b.network_stats(C).unwrap().shortcut_round_trip, None);
    let request = std::iter::from_fn(|| b.pop_datagram())
        .find(|packet| packet.destination == C)
        .unwrap();
    assert!(!c.receive_datagram(ms(2007), B, &request.bytes));
    assert!(b.set_shortcut(C, false));
    assert!(b.set_shortcut(C, true));
    assert!(!deliver(&mut c, &mut b, 2008));
    assert_eq!(b.network_stats(C).unwrap().shortcut_round_trip, None);
}

#[test]
fn late_shortcut_replies_cannot_replace_a_newer_measurement() {
    let mut b = node(B, &[A, C]);
    let mut c = node(C, &[A, B]);
    assert!(b.set_shortcut(C, true));
    assert!(c.set_shortcut(B, true));
    let ms = Duration::from_millis;
    let mut replies = Vec::new();
    for now in (0..=1500).step_by(250) {
        b.handle_timeout(ms(now));
        while let Some(packet) = b.pop_datagram() {
            if packet.destination == C {
                assert!(!c.receive_datagram(ms(now), B, &packet.bytes));
                replies.push(c.pop_datagram().unwrap().bytes);
            }
        }
    }
    assert_eq!(replies.len(), 4);
    assert!(!b.receive_datagram(ms(1520), C, &replies[2]));
    assert!(!b.receive_datagram(ms(1521), C, &replies[1]));
    assert_eq!(
        b.network_stats(C).unwrap().shortcut_round_trip,
        Some(ms(520))
    );
    assert!(!b.receive_datagram(ms(3500), C, &replies[3]));
    b.handle_timeout(ms(3520));
    assert_eq!(b.network_stats(C).unwrap().shortcut_round_trip, None);
}

#[test]
fn stale_source_challenge_cannot_certify_a_new_download() {
    let mut a = node(A, &[B]);
    let mut b = node(B, &[A]);
    let key = Key { id: C, serial: 3 };
    // Withdraw once before any packet has left the host, then again
    // after the challenge is in flight. Neither attempt can help round 3.
    a.download(key, 1, Tick::ZERO);
    a.forget(C);
    assert!(a.pop_datagram().is_none());
    a.download(key, 2, Tick::ZERO);
    assert!(deliver(&mut a, &mut b, 1));
    a.forget(C);
    a.download(key, 3, Tick::ZERO);
    assert!(!deliver(&mut b, &mut a, 2));
    assert_eq!(a.peers[&C].forward[&B].unstarted, None);
    assert!(deliver(&mut a, &mut b, 3));
    assert!(deliver(&mut b, &mut a, 4));
    assert_eq!(a.peers[&C].forward[&B].unstarted, Some(true));
    // Echo didn't open any connection to the learner at Bob.
    assert_eq!(b.route(C), None);
    assert!(!b.set_shortcut(C, true));
}

#[test]
fn full_history_groups_end_only_at_issued_rows_and_do_not_grant_gameplay() {
    let (mut game, mut a) = Rollback::<Byte>::online(A, A, [], options()).unwrap();
    let mut c = Network::<Byte>::join(C, A, options()).unwrap();
    let seed = a.prepare(C, POLICY).unwrap();
    for i in 0..45 {
        let step = game.advance_tick([], || Byte(i)).unwrap();
        a.apply(step.assignments.unwrap());
        a.apply(game.take_progress().unwrap().unwrap());
    }
    let mut groups = 0;
    while let Some(bytes) = a.pop_reliable(C) {
        if matches!(
            postcard::take_from_bytes::<Message>(&bytes).unwrap().0,
            Message::History
        ) {
            groups += 1;
            assert!(bytes.len() <= crate::archive::HISTORY_BYTES);
        }
        c.receive_reliable(A, &bytes);
        assert!(c.pop_event().unwrap().is_none());
    }
    assert_eq!(groups, 3); // 44 pairs of Past and Through, 32 parts per group.
    assert!(a.pop_datagram().is_none());
    let mut replay = c.start_replay(seed).unwrap();
    for i in 0..44 {
        let step = replay
            .advance_tick(c.drain_updates(), || panic!("learner sampled"))
            .unwrap();
        assert_eq!(
            step.batch.unwrap().steps[0].inputs.clients[0].input,
            Byte(i)
        );
        c.apply(replay.take_progress().unwrap().unwrap());
    }
    for _ in 0..3 {
        while let Some(bytes) = c.pop_reliable(A) {
            a.receive_reliable(C, &bytes);
        }
        while let Some(bytes) = a.pop_reliable(C) {
            c.receive_reliable(A, &bytes);
        }
    }
    assert_eq!(a.peers[&C].acked, Tick(44));
    assert_eq!(a.route(C), Some(Route::Preparing));
    assert!(a.drain_updates().next().is_none());
    assert!(a.pop_event().unwrap().is_none());
}

#[test]
fn malformed_or_nested_history_cannot_authorize_any_replay() {
    for tail in [Message::History.bytes(), Message::Cancel.bytes(), vec![255]] {
        let mut a = node(A, &[]);
        let mut c = Network::<Byte>::join(C, A, options()).unwrap();
        a.prepare(C, POLICY).unwrap();
        while let Some(bytes) = a.pop_reliable(C) {
            c.receive_reliable(A, &bytes);
        }
        let mut group = Message::History.bytes();
        group.extend(Message::Through(Tick(1), None).bytes());
        group.extend(tail);
        c.receive_reliable(A, &group);
        assert!(matches!(
            c.pop_event(),
            Err(SessionFailure::InvalidControl(A))
        ));
        assert_eq!(c.learner.as_ref().unwrap().until, Tick::ZERO);
    }
}

#[test]
fn late_marker_does_not_recreate_a_sealed_guest_route() {
    let mut b = node(B, &[A]);
    let key = Key { id: C, serial: 3 };
    b.receive_reliable(A, &Message::Won(key, 6).bytes());
    assert!(b.set_shortcut(C, true));
    b.receive_reliable(
        A,
        &Message::Stop(key, Tick::ZERO, Departure::Lost, false, None).bytes(),
    );
    assert_eq!(b.route(C), None);
    assert!(b.pop_reliable(A).is_some());
    b.receive_reliable(A, &Message::Commit(key, Tick::ZERO).bytes());
    assert_eq!(b.drain_updates().count(), 0);
    b.activate(
        crate::admission::Marker {
            key,
            lead: 8,
            prefix: 3,
        }
        .period(Tick(10))
        .unwrap(),
    );
    assert_eq!(b.route(C), None);
    assert!(matches!(
        b.drain_updates().next().unwrap().view(),
        Update::Left {
            client: C,
            end: Tick(21)
        }
    ));
    assert!(matches!(
        b.pop_event(),
        Ok(Some(Event::Disconnected { client: C, .. }))
    ));
}

// Charlie gets Bob directly. Drop every Charlie→Alice receipt for Bob,
// but let the two mandatory uploads carry their own reverse receipts. The
// authority's relay cursor can now be far older than the retained frames.
#[test]
fn a_stale_relay_receipt_is_neither_a_missing_prefix_nor_an_upload_ack() {
    let options = options();
    let (mut ra, mut a) = Rollback::<Byte>::online(A, A, [B, C], options).unwrap();
    let (mut rb, mut b) = Rollback::<Byte>::online(B, A, [A, C], options).unwrap();
    let (mut rc, mut c) = Rollback::<Byte>::online(C, A, [A, B], options).unwrap();
    assert!(b.set_shortcut(C, true));
    let n = HISTORY + LEAD + 16;
    for i in 0..n {
        let now = Duration::from_millis(i.into());
        for (r, net) in [(&mut ra, &mut a), (&mut rb, &mut b), (&mut rc, &mut c)] {
            let step = r
                .advance_tick(net.drain_updates(), || Byte(i as u8))
                .unwrap();
            assert!(step.batch.is_some());
            net.apply(step.assignments.unwrap());
            net.apply(r.take_progress().unwrap().unwrap());
            net.events.check().unwrap();
        }
        while let Some(packet) = a.pop_datagram() {
            let recipient = if packet.destination == B {
                &mut b
            } else {
                &mut c
            };
            assert!(recipient.receive_datagram(now, A, &packet.bytes));
        }
        while let Some(packet) = c.pop_datagram() {
            assert_eq!(packet.destination, A);
            assert!(a.receive_datagram(now, C, &packet.bytes));
        }
        if i == n - 4 {
            assert!(b.set_shortcut(C, false));
        }
        while let Some(packet) = b.pop_datagram() {
            let recipient = if packet.destination == A {
                &mut a
            } else {
                &mut c
            };
            assert!(recipient.receive_datagram(now, B, &packet.bytes));
        }
        while c.pop_datagram().is_some() {}
        while let Some(packet) = a.pop_datagram() {
            if packet.destination == B {
                assert!(b.receive_datagram(now, A, &packet.bytes));
            }
        }
        a.events.check().unwrap();
        assert_eq!(a.peers[&C].forward[&B].acked, Tick::ZERO);
    }
    assert_eq!(a.peers[&B].rx.until, Tick(n));
    assert_eq!(c.peers[&B].rx.until, Tick(n - 4));
    assert_eq!(a.peers[&B].rx.recent.len(), (HISTORY + LEAD) as usize);

    // No fresh production and no direct link. Alice's timer alone must
    // recover the missing originals and receive a real cumulative receipt.
    let now = Duration::from_secs(10);
    a.handle_timeout(now);
    while let Some(packet) = a.pop_datagram() {
        if packet.destination == C {
            c.receive_datagram(now, A, &packet.bytes);
        }
    }
    assert_eq!(c.peers[&B].rx.until, Tick(n));
    assert_eq!(a.peers[&C].forward[&B].acked, Tick::ZERO);
    while let Some(packet) = c.pop_datagram() {
        assert_eq!(packet.destination, A);
        assert!(a.receive_datagram(now, C, &packet.bytes));
    }
    assert_eq!(a.peers[&C].forward[&B].acked, Tick(n));
    assert_eq!(a.peers[&B].rx.until, Tick(n));
    let mut inputs = Vec::new();
    for update in c.drain_updates() {
        if let Fact::Inputs { key, values, .. } = update.0
            && key.id == B
        {
            inputs.extend(values);
        }
    }
    assert_eq!(
        inputs,
        ((n - 4)..n).map(|i| Byte(i as u8)).collect::<Vec<_>>()
    );
}

fn ordered(from: &mut Network<Byte>, to: &mut Network<Byte>) {
    while let Some(bytes) = from.pop_reliable(to.local) {
        to.receive_reliable(from.local, &bytes);
        to.events.check().unwrap();
    }
}

#[test]
fn an_incumbent_echo_cannot_replace_a_started_stream_receipt() {
    let (mut ra, mut a) = Rollback::<Byte>::online(A, A, [B], options()).unwrap();
    let (mut rb, mut b) = Rollback::<Byte>::online(B, A, [A], options()).unwrap();
    let mut c = Network::<Byte>::join(C, A, options()).unwrap();
    let seed = a.prepare(C, POLICY).unwrap();
    for (r, net) in [(&mut ra, &mut a), (&mut rb, &mut b)] {
        net.apply(
            r.advance_tick([], || Byte(30))
                .unwrap()
                .assignments
                .unwrap(),
        );
        net.apply(r.take_progress().unwrap().unwrap());
    }
    // Keep Bob's already assigned first input in flight until after his echo.
    let delayed = b.pop_datagram().unwrap();
    assert_eq!(delayed.destination, A);
    ordered(&mut a, &mut c);
    let mut rc = c.start_replay(seed).unwrap();
    assert!(
        rc.advance_tick(c.drain_updates(), || panic!("learner sampled"))
            .unwrap()
            .batch
            .is_none()
    );
    c.apply(rc.take_progress().unwrap().unwrap());
    ordered(&mut c, &mut a);
    ordered(&mut a, &mut c);

    // The source and basis are installed, but Charlie hasn't sent Ready.
    // Even a well-formed copy must not enter the decoder at this point.
    assert_eq!(c.route(B), Some(Route::Preparing));
    assert!(!b.set_shortcut(C, true));
    let mut early = postcard::to_allocvec(&(
        0u8,
        c.key.serial.max(b.key.serial),
        1u8,
        b.key.serial,
        Tick::ZERO,
        1u8,
    ))
    .unwrap();
    early.extend_from_slice(&b.output.records[&Tick::ZERO].bytes);
    assert!(!c.receive_datagram(Duration::ZERO, B, &early));
    assert_eq!(c.peers[&B].rx.until, Tick::ZERO);
    assert!(c.pop_datagram().is_none());

    ordered(&mut c, &mut a);
    assert!(a.pop_reliable(B).is_none());
    while let Some(packet) = a.pop_datagram() {
        let to = if packet.destination == C {
            &mut c
        } else {
            &mut b
        };
        assert!(to.receive_datagram(Duration::ZERO, A, &packet.bytes));
    }
    assert!(deliver(&mut b, &mut a, 1));
    assert!(deliver(&mut c, &mut a, 2));
    assert_eq!(a.peers[&C].forward[&B].unstarted, Some(false));
    assert_eq!(a.peers[&C].acked, Tick(1));
    assert!(a.pop_reliable(B).is_none());
    assert_eq!(a.route(C), Some(Route::Preparing));
    assert!(a.receive_datagram(Duration::from_millis(3), B, &delayed.bytes));
    while let Some(packet) = a.pop_datagram() {
        let to = if packet.destination == C {
            &mut c
        } else {
            &mut b
        };
        assert!(to.receive_datagram(Duration::from_millis(4), A, &packet.bytes));
    }
    assert!(c.drain_updates().next().is_none());
    assert!(a.pop_reliable(B).is_none());
    assert_eq!(a.route(C), Some(Route::Preparing));
    assert!(deliver(&mut c, &mut a, 5));
    assert_eq!(a.peers[&C].forward[&B].acked, Tick(1));
    ordered(&mut a, &mut b);
    assert_eq!(a.route(C), Some(Route::Committed));
    assert_eq!(b.route(C), Some(Route::Committed));
    ordered(&mut a, &mut c);
    assert_eq!(c.drain_updates().count(), 3); // Live, Alice and Bob exactly once.
    assert!(c.receive_datagram(Duration::from_millis(6), B, &early));
    assert!(c.drain_updates().next().is_none());
}

#[test]
fn the_slowest_guest_sets_pace_without_a_shortcut_or_an_authority_step() {
    // Alice and Bob have both finished six ticks. Different delays make
    // assignment frontiers useless for comparing their progress.
    let (mut ra, mut a) = Rollback::<Byte>::online(A, A, [B, C], options()).unwrap();
    let (mut rb, mut b) = Rollback::<Byte>::online(B, A, [A, C], options()).unwrap();
    let (mut rc, mut c) = Rollback::<Byte>::online(C, A, [A, B], options()).unwrap();
    ra.set_target_input_delay(11).unwrap();
    rb.set_target_input_delay(1).unwrap();
    for (r, net) in [(&mut ra, &mut a), (&mut rb, &mut b)] {
        for _ in 0..6 {
            let step = r.advance_tick([], Byte::default).unwrap();
            assert!(step.batch.is_some());
            net.apply(step.assignments.unwrap());
            net.apply(r.take_progress().unwrap().unwrap());
        }
        while net.pop_datagram().is_some() {}
    }
    assert_ne!(a.output.until, b.output.until);
    assert_eq!(b.tick_advantage(), 0.0);
    assert_eq!(b.network_stats(C).unwrap().last_received, None);
    let ms = Duration::from_millis;
    for start in [0, 250] {
        b.handle_timeout(ms(start));
        // Alice can reply and forward while simulation is frozen. No guest
        // socket exists and neither guest sends a probe directly.
        assert!(deliver(&mut b, &mut a, start + 40));
        assert!(deliver(&mut b, &mut a, start + 41));
        assert_eq!(
            a.network_stats(B).unwrap().last_received,
            Some(ms(start + 41))
        );
        assert!(deliver(&mut a, &mut b, start + 80));
        assert!(deliver(&mut a, &mut c, start + 81));
        assert_eq!(
            c.network_stats(B).unwrap().last_received,
            Some(ms(start + 81))
        );
        assert_eq!(
            c.network_stats(A).unwrap().last_received,
            Some(ms(start + 81))
        );
        assert!(deliver(&mut c, &mut a, start + 121));
        let pong = a.pop_datagram().unwrap();
        assert_eq!(pong.destination, B);
        assert!(b.receive_datagram(ms(start + 160), A, &pong.bytes));
        assert!(!b.receive_datagram(ms(start + 200), A, &pong.bytes));
        let alice = b.network_stats(A).unwrap();
        let charlie = b.network_stats(C).unwrap();
        assert_eq!(alice.round_trip, Some(ms(80)));
        assert_eq!(alice.tick_advantage, 0.0);
        assert_eq!(charlie.round_trip, Some(ms(160)));
        assert_eq!(charlie.last_received, Some(ms(start + 160)));
        assert_eq!(alice.last_received, Some(ms(start + 160)));
        assert_eq!(b.tick_advantage(), charlie.tick_advantage);
        if start == 0 {
            assert_eq!(charlie.tick_advantage, 6.0);
            for _ in 0..4 {
                let step = rc.advance_tick([], Byte::default).unwrap();
                c.apply(step.assignments.unwrap());
                c.apply(rc.take_progress().unwrap().unwrap());
            }
            while c.pop_datagram().is_some() {}
        } else {
            assert_eq!(charlie.tick_advantage, 6.0 - 0.15 * 4.0);
            a.connection_lost(C);
            ordered(&mut a, &mut b);
            assert!(b.network_stats(C).is_none());
            assert_eq!(b.tick_advantage(), 0.0);
            assert!(!b.receive_datagram(ms(999), A, &pong.bytes));
            assert_eq!(b.network_stats(A).unwrap().last_received, Some(ms(410)));
        }
    }
}

#[test]
fn a_shortcut_opens_at_the_first_delta_even_if_the_upload_ack_wins() {
    for (delay, limit) in [(4, 1160), (127, 64)] {
        let settings = Options {
            target_bytes: limit,
            max_bytes: limit,
            ..Options::default()
        };
        let (_, mut a) = Rollback::<Byte>::online(A, A, [B, C], settings).unwrap();
        let (mut rb, mut b) = Rollback::<Byte>::online(B, A, [A, C], settings).unwrap();
        let (_, mut c) = Rollback::<Byte>::online(C, A, [A, B], settings).unwrap();
        rb.set_target_input_delay(delay).unwrap();
        assert!(b.set_shortcut(C, true));
        b.apply(
            rb.advance_tick([], || Byte(9))
                .unwrap()
                .assignments
                .unwrap(),
        );
        let mut copies = Vec::new();
        while let Some(packet) = b.pop_datagram() {
            assert!(packet.bytes.len() <= limit);
            if packet.destination == C {
                copies.push(packet.bytes);
                continue;
            }
            assert_eq!(packet.destination, A);
            assert!(a.receive_datagram(Duration::ZERO, B, &packet.bytes));
            // Deliver each upload ACK immediately. Drop all relayed inputs.
            while let Some(reply) = a.pop_datagram() {
                if reply.destination == B {
                    assert!(b.receive_datagram(Duration::ZERO, A, &reply.bytes));
                }
            }
        }
        assert_eq!(b.network_stats(A).unwrap().unacked_inputs, 0);
        assert_eq!(copies.len() > 1, delay == 127);
        for packet in &copies {
            assert!(c.receive_datagram(Duration::ZERO, B, packet));
        }
        assert_eq!(c.network_stats(B).unwrap().received_until, Tick(delay + 1));
        let values: Vec<_> = c
            .drain_updates()
            .flat_map(|u| match u.0 {
                Fact::Inputs { values, .. } => values,
                _ => panic!("unexpected membership change"),
            })
            .collect();
        assert_eq!(values.len(), delay as usize + 1);
        assert!(values[..delay as usize].iter().all(|v| *v == Byte(0)));
        assert_eq!(values[delay as usize], Byte(9));
        b.handle_timeout(RESEND);
        let mut probes = 0;
        while let Some(retry) = b.pop_datagram() {
            if retry.destination == C {
                let generation = b.key.serial.max(b.peers[&C].serial);
                assert_eq!(
                    retry.bytes,
                    Header::ShortcutPing(RESEND).bytes(generation, None)
                );
                probes += 1;
            } else {
                assert_eq!(retry.destination, A);
            }
        }
        assert_eq!(probes, 1);
    }
}

// Poll both logical paths. Charlie has no timing socket to Bob. The two
// return times are 100 ms for Alice and 160 ms for Bob via Alice. Losing
// Bob's return leg must not stop fresh probes or Alice's measurements.
fn guest_probes(
    a: &mut Network<Byte>,
    b: &mut Network<Byte>,
    c: &mut Network<Byte>,
    start: u64,
    lose_reply: bool,
) {
    c.handle_timeout(Duration::from_millis(start));
    assert!(deliver(c, a, start + 50));
    assert!(deliver(c, a, start + 50));
    assert!(deliver(a, b, start + 80));
    assert!(deliver(a, c, start + 100));
    if lose_reply {
        assert_eq!(b.pop_datagram().unwrap().destination, A);
    } else {
        assert!(deliver(b, a, start + 110));
        assert!(deliver(a, c, start + 160));
    }
    while c.pop_datagram().is_some() {}
}

#[test]
fn fresh_direct_inputs_and_new_probes_do_not_extend_an_old_pacing_sample() {
    let (mut ra, mut a) = Rollback::<Byte>::online(A, A, [B, C], options()).unwrap();
    let (mut rb, mut b) = Rollback::<Byte>::online(B, A, [A, C], options()).unwrap();
    let (mut rc, mut c) = Rollback::<Byte>::online(C, A, [A, B], options()).unwrap();
    assert!(b.set_shortcut(C, true));
    for (r, net, delay, steps) in [
        (&mut ra, &mut a, 3, 7),
        (&mut rb, &mut b, 0, 1),
        (&mut rc, &mut c, 3, 7),
    ] {
        r.set_target_input_delay(delay).unwrap();
        for _ in 0..steps {
            let step = r.advance_tick([], Byte::default).unwrap();
            assert!(step.batch.is_some());
            net.apply(step.assignments.unwrap());
            net.apply(r.take_progress().unwrap().unwrap());
        }
        while net.pop_datagram().is_some() {}
    }
    guest_probes(&mut a, &mut b, &mut c, 0, false);
    assert_eq!(
        c.network_stats(B).unwrap().round_trip,
        Some(Duration::from_millis(160))
    );
    assert_eq!(c.tick_advantage(), 6.0);
    guest_probes(&mut a, &mut b, &mut c, 250, true);

    // Bob catches up. His healthy shortcut carries every missing record,
    // but no assignment or receipt tells Charlie Bob's completed tick.
    let mut duplicate = None;
    for now in (400..=450).step_by(10) {
        let step = rb.advance_tick([], Byte::default).unwrap();
        assert!(step.batch.is_some());
        b.apply(step.assignments.unwrap());
        b.apply(rb.take_progress().unwrap().unwrap());
        while let Some(packet) = b.pop_datagram() {
            if packet.destination == C {
                assert!(c.receive_datagram(Duration::from_millis(now), B, &packet.bytes));
                duplicate = Some(packet.bytes);
            }
        }
    }
    assert_eq!(rb.next_tick(), rc.next_tick());
    assert_eq!(c.network_stats(B).unwrap().received_until, Tick(7));
    for start in (500..=2000).step_by(250) {
        guest_probes(&mut a, &mut b, &mut c, start, true);
    }
    let fresh = Duration::from_millis(2159);
    assert!(c.receive_datagram(fresh, B, &duplicate.unwrap()));
    c.handle_timeout(fresh);
    assert_eq!(c.tick_advantage(), 6.0);
    let expiry = Duration::from_millis(2160);
    let deadline = c.next_timeout();
    c.handle_timeout(expiry);
    assert_eq!(c.tick_advantage(), 0.0);
    assert_eq!(deadline, Some(expiry));
    let bob = c.network_stats(B).unwrap();
    assert_eq!(bob.last_received, Some(fresh));
    assert_eq!(bob.round_trip, None);
    assert_eq!(bob.tick_advantage, 0.0);
    assert_eq!(c.route(B), Some(Route::Playing));
    assert_eq!(
        c.network_stats(A).unwrap().round_trip,
        Some(Duration::from_millis(100))
    );
    assert_eq!(c.tick_advantage(), 0.0);
    while c.pop_datagram().is_some() {}
    for start in (2250..=3500).step_by(250) {
        guest_probes(&mut a, &mut b, &mut c, start, true);
    }
    assert_eq!(c.tick_advantage(), 0.0);
    guest_probes(&mut a, &mut b, &mut c, 3750, false);
    assert_eq!(
        c.network_stats(B).unwrap().round_trip,
        Some(Duration::from_millis(160))
    );
    assert_eq!(c.tick_advantage(), 0.0);
}
