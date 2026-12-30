use super::{
    Transport,
    link::Control,
    mesh::Mesh,
    model::Controls,
    scenario::{IDS, Scenario},
};
use ggrsx::{AdvanceError, Departure, Desync, Event, Options, Rollback, SyncTest, Tick};
use std::{
    num::{NonZeroU16, NonZeroU32},
    time::Duration,
};

#[test]
fn early_comparison_waits_for_the_corrected_snapshot() {
    let [a, b, _, _] = IDS;
    for corrected in [22, 33] {
        let options = Options {
            max_prediction: 1,
            checksum_interval: Some(NonZeroU32::MIN),
            ..Options::default()
        };
        let (mut ra, mut na) = Rollback::<Controls>::online(a, a, [b], options).unwrap();
        let (mut rb, mut nb) = Rollback::<Controls>::online(b, a, [a], options).unwrap();
        let issued = ra.advance_tick([], Controls::default).unwrap();
        na.apply(issued.assignments.unwrap());
        assert_eq!(ra.submit_checksum(Tick(1), 11), None);
        na.apply(ra.take_progress().unwrap().unwrap());
        nb.receive_datagram(Duration::ZERO, a, &na.pop_datagram().unwrap().bytes);
        let actual = rb
            .advance_tick(nb.drain_updates(), || Controls {
                number: 1,
                ..Default::default()
            })
            .unwrap();
        nb.apply(actual.assignments.unwrap());
        assert_eq!(rb.submit_checksum(Tick(1), 22), None);
        nb.apply(rb.take_progress().unwrap().unwrap());
        na.receive_reliable(b, &nb.pop_reliable(a).unwrap());
        assert!(na.pop_event().unwrap().is_none());
        let stalled = ra.advance_tick([], Controls::default).unwrap();
        na.apply(stalled.assignments.unwrap());
        assert!(stalled.batch.is_none());
        assert!(ra.take_progress().unwrap().is_none());
        while let Some(packet) = nb.pop_datagram() {
            na.receive_datagram(Duration::ZERO, b, &packet.bytes);
        }
        let replay = ra
            .advance_tick(na.drain_updates(), || unreachable!())
            .unwrap()
            .batch
            .unwrap();
        assert_eq!(replay.start, Tick(0));
        assert_eq!(ra.confirmed_until(), Tick(1));
        for step in replay.steps {
            assert_eq!(ra.submit_checksum(step.snapshot_tick, corrected), None);
        }
        assert!(na.pop_event().unwrap().is_none());
        na.apply(ra.take_progress().unwrap().unwrap());
        if corrected != 22 {
            let Some(Event::Desync(mismatch)) = na.pop_event().unwrap() else {
                panic!("missed corrected mismatch")
            };
            assert_eq!(
                mismatch,
                Desync {
                    tick: Tick(1),
                    first: (b, 22),
                    second: (a, 33)
                }
            );
        }
        assert!(na.pop_event().unwrap().is_none());
    }
}

#[test]
fn matching_prediction_is_reported_without_reexecuting_it() {
    let [a, b, _, _] = IDS;
    let options = Options {
        max_prediction: 1,
        checksum_interval: Some(NonZeroU32::MIN),
        ..Options::default()
    };
    let (mut ra, mut na) = Rollback::<Controls>::online(a, a, [b], options).unwrap();
    let (mut rb, mut nb) = Rollback::<Controls>::online(b, a, [a], options).unwrap();
    nb.apply(
        rb.advance_tick([], Controls::default)
            .unwrap()
            .assignments
            .unwrap(),
    );
    assert_eq!(rb.submit_checksum(Tick(1), 77), None);
    nb.apply(rb.take_progress().unwrap().unwrap());
    assert!(nb.pop_reliable(a).is_none());
    na.apply(
        ra.advance_tick([], Controls::default)
            .unwrap()
            .assignments
            .unwrap(),
    );
    nb.receive_datagram(Duration::ZERO, a, &na.pop_datagram().unwrap().bytes);
    let next = rb
        .advance_tick(nb.drain_updates(), Controls::default)
        .unwrap();
    assert_eq!(next.batch.unwrap().start, Tick(1));
    nb.apply(next.assignments.unwrap());
    assert!(nb.pop_reliable(a).is_none());
    assert_eq!(
        rb.take_progress().unwrap_err(),
        AdvanceError::MissingChecksum(Tick(2))
    );
    assert_eq!(rb.submit_checksum(Tick(2), 88), None);
    nb.apply(rb.take_progress().unwrap().unwrap());
    assert_eq!(
        Control::read(&nb.pop_reliable(a).unwrap(), &[]),
        Control::Checksum(1, 77)
    );
    assert!(nb.pop_reliable(a).is_none());
}

#[test]
fn a_missing_replay_checksum_cannot_discard_an_irrevocable_end() {
    let [a, b, _, _] = IDS;
    let options = Options {
        sync_test: SyncTest::Replay {
            distance: NonZeroU16::MIN,
            verify: true,
        },
        ..Options::default()
    };
    for (actual, repeated) in [(true, 5), (true, 6), (false, 6)] {
        let (mut ra, mut na) = Rollback::<Controls>::online(a, a, [b], options).unwrap();
        let (mut rb, mut nb) = Rollback::<Controls>::online(b, a, [a], options).unwrap();
        if actual {
            nb.apply(
                rb.advance_tick([], Controls::default)
                    .unwrap()
                    .assignments
                    .unwrap(),
            );
            na.receive_datagram(Duration::ZERO, b, &nb.pop_datagram().unwrap().bytes);
        }
        let first = ra
            .advance_tick(na.drain_updates(), Controls::default)
            .unwrap();
        na.apply(first.assignments.unwrap());
        na.connection_lost(b);
        assert!(
            matches!(na.pop_event().unwrap(),Some(Event::Disconnected {client,..}) if client == b)
        );
        assert_eq!(
            ra.take_progress().unwrap_err(),
            AdvanceError::MissingChecksum(Tick(1))
        );
        assert_eq!(
            ra.advance_tick(na.drain_updates(), || unreachable!())
                .unwrap_err(),
            AdvanceError::MissingChecksum(Tick(1))
        );
        assert_eq!(ra.submit_checksum(Tick(1), 5), None);
        na.apply(ra.take_progress().unwrap().unwrap());
        let next = ra.advance_tick([], Controls::default).unwrap();
        na.apply(next.assignments.unwrap());
        let batch = next.batch.unwrap();
        assert_eq!(batch.start, Tick(0));
        assert_eq!(batch.steps.len(), 2);
        assert_eq!(
            batch.steps[usize::from(actual)].inputs.membership_changes,
            [ggrsx::MembershipChange::Left(b)]
        );
        let mismatch = ra.submit_checksum(Tick(1), repeated);
        assert_eq!(
            mismatch,
            (actual && repeated != 5).then_some(Desync {
                tick: Tick(1),
                first: (a, 5),
                second: (a, 6)
            })
        );
        assert_eq!(ra.submit_checksum(Tick(2), 8), None);
    }
}

#[test]
fn the_oldest_unchanged_snapshot_is_verified_across_a_departure() {
    let [a, b, _, _] = IDS;
    let options = Options {
        max_prediction: 8,
        sync_test: SyncTest::Replay {
            distance: NonZeroU16::new(130).unwrap(),
            verify: true,
        },
        ..Options::default()
    };
    let (mut rollback, mut host) = Rollback::<Controls>::online(a, a, [b], options).unwrap();
    let (mut guest, mut sender) = Rollback::<Controls>::online(b, a, [a], options).unwrap();
    let first = guest.advance_tick([], Controls::default).unwrap();
    sender.apply(first.assignments.unwrap());
    assert!(host.receive_datagram(Duration::ZERO, b, &sender.pop_datagram().unwrap().bytes));

    // B's input at tick zero remains actual even after B leaves at tick one.
    // At tip 131, snapshot one is the oldest result still being verified.
    for tip in 1..=131 {
        if tip == 2 {
            host.connection_lost(b);
            let Some(Event::Disconnected { client, reason }) = host.pop_event().unwrap() else {
                panic!("missing departure");
            };
            assert_eq!((client, reason), (b, Departure::Lost));
        }

        let issued = rollback
            .advance_tick(host.drain_updates(), Controls::default)
            .unwrap();
        host.apply(issued.assignments.unwrap());
        let batch = issued.batch.unwrap();
        assert_eq!(rollback.next_tick(), Tick(tip));
        assert_eq!(batch.start, Tick(0));
        assert_eq!(batch.steps.len(), tip as usize);
        assert_eq!(batch.steps[0].inputs.clients[0].client, b);
        assert_eq!(batch.steps[0].inputs.clients[0].input, Controls::default());
        if tip > 1 {
            assert_eq!(
                batch.steps[1].inputs.membership_changes,
                [ggrsx::MembershipChange::Left(b)]
            );
        }

        for (snapshot, step) in (1..=tip).zip(batch.steps) {
            assert_eq!(step.snapshot_tick, Tick(snapshot));
            assert!(step.needs_checksum);
            let changed = tip == 131 && step.snapshot_tick == Tick(1);
            let mismatch = rollback.submit_checksum(step.snapshot_tick, u128::from(changed));
            assert_eq!(
                mismatch,
                changed.then_some(Desync {
                    tick: Tick(1),
                    first: (a, 0),
                    second: (a, 1)
                }),
                "replaying {:?} at tip {tip}",
                step.snapshot_tick
            );
        }
        host.apply(rollback.take_progress().unwrap().unwrap());
        assert!(host.pop_event().unwrap().is_none());
    }
}

#[test]
fn departure_discards_only_the_departing_comparisons() {
    let [a, b, c, _] = IDS;
    let options = Options {
        checksum_interval: Some(NonZeroU32::MIN),
        max_prediction: 0,
        sync_test: SyncTest::Replay {
            distance: NonZeroU16::new(130).unwrap(),
            verify: true,
        },
        ..Options::default()
    };
    let mut games = [a, b, c].map(|id| {
        Rollback::<Controls>::online(
            id,
            a,
            [a, b, c].into_iter().filter(|&other| other != id),
            options,
        )
        .unwrap()
    });
    assert!(games[1].1.set_shortcut(c, true));
    for i in 0..3 {
        let (r, n) = &mut games[i];
        let first = r.advance_tick([], Controls::default).unwrap();
        assert!(first.batch.is_none());
        n.apply(first.assignments.unwrap());
        while let Some(packet) = games[i].1.pop_datagram() {
            let j = super::scenario::index(packet.destination);
            // C sees both survivors and finalizes snapshot 1; neither
            // survivor receives C's own gameplay before its link closes.
            if i != 2 {
                games[j]
                    .1
                    .receive_datagram(Duration::ZERO, IDS[i], &packet.bytes);
            }
        }
    }
    let [(mut ra, mut na), (mut rb, mut nb), (mut rc, mut nc)] = games;
    let shot = rc
        .advance_tick(nc.drain_updates(), || unreachable!())
        .unwrap()
        .batch
        .unwrap();
    assert_eq!(shot.steps[0].inputs.clients.len(), 3);
    assert_eq!(rc.submit_checksum(Tick(1), 99), None);
    nc.apply(rc.take_progress().unwrap().unwrap());
    na.receive_reliable(c, &nc.pop_reliable(a).unwrap());
    na.connection_lost(c);
    nb.receive_reliable(a, &na.pop_reliable(b).unwrap());
    na.receive_reliable(b, &nb.pop_reliable(a).unwrap());
    nb.receive_reliable(a, &na.pop_reliable(b).unwrap());
    for (r, n, value) in [(&mut ra, &mut na, 41), (&mut rb, &mut nb, 42)] {
        assert!(
            matches!(n.pop_event().unwrap(),Some(Event::Disconnected {client,..}) if client == c)
        );
        let next = r
            .advance_tick(n.drain_updates(), || unreachable!())
            .unwrap();
        assert_eq!(next.batch.unwrap().steps[0].inputs.clients.len(), 2);
        assert_eq!(r.confirmed_until(), Tick(0));
        assert_eq!(r.submit_checksum(Tick(1), value), None);
        n.apply(r.take_progress().unwrap().unwrap());
        assert!(n.pop_event().unwrap().is_none());
    }
    na.receive_reliable(b, &nb.pop_reliable(a).unwrap());
    let Some(Event::Desync(mismatch)) = na.pop_event().unwrap() else {
        panic!("lost survivor comparison")
    };
    assert_eq!(
        mismatch,
        Desync {
            tick: Tick(1),
            first: (a, 41),
            second: (b, 42)
        }
    );
    assert!(na.pop_event().unwrap().is_none());
}

#[test]
fn unsent_survivor_reports_follow_membership_and_precede_effects() {
    let mut settings = Scenario::fixed(3, 8);
    settings.interval = 1;
    for player in &mut settings.players {
        player.replay = 130;
        player.verify = true;
    }
    let mut mesh = Mesh::new(settings);
    for _ in 0..8 {
        for i in 0..3 {
            for packet in mesh.turn(i) {
                mesh.receive(&packet);
            }
        }
    }
    assert_eq!(mesh.nodes[1].game.committed, 0);
    assert!(mesh.nodes[1].game.settled >= 7);
    mesh.remove(2, Departure::Lost);
    mesh.flush(0, 1);
    assert_eq!(mesh.one(1, 0), Control::Report(2, 8));
    assert!(matches!(mesh.one(1, 0), Control::Checksum(1, _)));
    mesh.flush(0, 1);
    assert_eq!(mesh.nodes[0].game.committed, 0);
    Transport::default().heal(&mut mesh);
    assert!(mesh.nodes[1].game.shots.contains(&(IDS[2], 7)));
}

fn backpressure(blocked: bool) -> Vec<(u32, u32)> {
    let mut settings = Scenario::fixed(2, 8);
    settings.interval = 1;
    let mut mesh = Mesh::new(settings);
    let mut packets = std::collections::VecDeque::new();
    let mut progress = Vec::new();
    for frame in 0..550 {
        mesh.time = frame * 15;
        while packets.front().is_some_and(|(due, _)| *due <= frame) {
            let (_, packet) = packets.pop_front().unwrap();
            mesh.receive(&packet);
        }
        for i in 0..2 {
            mesh.timer(i);
            for packet in mesh.turn(i) {
                packets.push_back((frame + 4, packet));
            }
        }
        if !blocked || frame >= 420 {
            mesh.flush(1, 0);
            if frame == 420 && blocked {
                let guest = &mesh.nodes[1];
                assert_eq!(guest.sent_checksums.len(), 128);
                assert_eq!(guest.sent_checksums[0].0, guest.game.settled - 127);
            }
        }
        progress.push((mesh.nodes[0].game.committed, mesh.nodes[1].game.committed));
    }
    assert!(mesh.nodes[1].sent_checksums.iter().any(|&(n, _)| n == 500));
    progress
}

#[test]
fn a_blocked_writer_does_not_slow_confirmation() {
    let live = backpressure(false);
    let blocked = backpressure(true);
    assert_eq!(live, blocked);
    assert!(live.last().unwrap().0 > 500);
}

#[test]
fn the_authority_compares_new_results_after_the_report_window_rolls_over() {
    let [a, b, _, _] = IDS;
    let options = Options {
        max_prediction: 0,
        checksum_interval: Some(NonZeroU32::MIN),
        ..Options::default()
    };

    for blocked in [true, false] {
        let (mut host_game, mut host) = Rollback::<Controls>::online(a, a, [b], options).unwrap();
        let (mut guest_game, mut guest) = Rollback::<Controls>::online(b, a, [a], options).unwrap();
        let mut delivered = 0;

        for tick in 1..=501 {
            let now = Duration::from_millis(u64::from(tick) * 16);
            for (game, network) in [(&mut host_game, &mut host), (&mut guest_game, &mut guest)] {
                let stalled = game
                    .advance_tick(network.drain_updates(), Controls::default)
                    .unwrap();
                network.apply(stalled.assignments.unwrap());
                assert!(stalled.batch.is_none() && game.take_progress().unwrap().is_none());
                network.handle_timeout(now);
            }

            while let Some(packet) = host.pop_datagram() {
                guest.receive_datagram(now, a, &packet.bytes);
            }
            while let Some(packet) = guest.pop_datagram() {
                host.receive_datagram(now, b, &packet.bytes);
            }

            // Finish both lockstep steps before delivering any reports. Only
            // the guest's result at snapshot 500 differs from the host's.
            for (game, network, value) in [
                (&mut host_game, &mut host, 0),
                (&mut guest_game, &mut guest, u128::from(tick == 500)),
            ] {
                let retry = game
                    .advance_tick(network.drain_updates(), || unreachable!())
                    .unwrap();
                assert!(retry.assignments.is_none());
                let batch = retry.batch.unwrap();
                assert_eq!(batch.steps.len(), 1);
                assert_eq!(batch.steps[0].snapshot_tick, Tick(tick));
                assert_eq!(game.confirmed_until(), Tick(tick));
                assert_eq!(game.submit_checksum(Tick(tick), value), None);
                network.apply(game.take_progress().unwrap().unwrap());
                assert!(network.pop_event().unwrap().is_none());
            }

            if blocked && tick < 420 {
                continue;
            }

            // The first drain after the blockage holds exactly 293..=420.
            // Snapshot 500 is the 208th delivery, beyond either 128-entry window.
            let first = if blocked && tick == 420 { 293 } else { tick };
            for snapshot in first..=tick {
                let bytes = guest.pop_reliable(a).unwrap();
                assert_eq!(
                    Control::read(&bytes, &[]),
                    Control::Checksum(snapshot, u128::from(snapshot == 500))
                );
                host.receive_reliable(b, &bytes);
                delivered += 1;
                if snapshot == 500 {
                    assert_eq!(delivered, if blocked { 208 } else { 500 });
                    let Some(Event::Desync(mismatch)) = host.pop_event().unwrap() else {
                        panic!("missed disagreement at snapshot 500 after {delivered} reports");
                    };
                    assert_eq!(
                        mismatch,
                        Desync {
                            tick: Tick(500),
                            first: (a, 0),
                            second: (b, 1)
                        }
                    );
                }
                assert!(host.pop_event().unwrap().is_none());
            }
            assert!(guest.pop_reliable(a).is_none());
        }
    }
}

#[test]
fn a_fast_departing_guest_cannot_evict_a_survivor_comparison() {
    let [a, b, c, _] = IDS;
    let options = Options {
        max_prediction: 0,
        checksum_interval: Some(NonZeroU32::MIN),
        ..Options::default()
    };
    let mut games = [a, b, c].map(|id| {
        Rollback::<Controls>::online(
            id,
            a,
            [a, b, c].into_iter().filter(|&other| other != id),
            options,
        )
        .unwrap()
    });
    for (r, _) in &mut games[..2] {
        r.set_target_input_delay(127).unwrap();
    }

    // A and B each send 128 inputs at startup, then sample once on the
    // stall at tick 1. Their reliable channel is blocked in both directions.
    // C gets all 129 inputs but the survivors only get C's first one.
    for turn in 0..3 {
        for (i, (r, n)) in games.iter_mut().enumerate() {
            if i == 2 && turn != 0 {
                continue;
            }
            let work = r
                .advance_tick(n.drain_updates(), Controls::default)
                .unwrap();
            if let Some(group) = work.assignments {
                n.apply(group);
            }
            if let Some(batch) = work.batch {
                assert_eq!(turn, 1);
                assert_eq!(batch.steps.len(), 1);
                assert_eq!(
                    r.submit_checksum(Tick(1), if i == 0 { 41 } else { 42 }),
                    None
                );
            }
            if let Some(progress) = r.take_progress().unwrap() {
                n.apply(progress);
            }
        }
        // Flush Alice again after the uploads, before advancing a game.
        for i in [0, 1, 2, 0] {
            let source = IDS[i];
            while let Some(packet) = games[i].1.pop_datagram() {
                let dest = super::scenario::index(packet.destination);
                games[dest]
                    .1
                    .receive_datagram(Duration::ZERO, source, &packet.bytes);
            }
        }
    }
    let [(mut ra, mut na), (mut rb, mut nb), (mut rc, mut nc)] = games;
    assert_eq!(
        (ra.confirmed_until(), rb.confirmed_until()),
        (Tick(1), Tick(1))
    );
    for tick in 1..=129 {
        let work = rc
            .advance_tick(nc.drain_updates(), Controls::default)
            .unwrap();
        if let Some(group) = work.assignments {
            nc.apply(group);
        }
        assert_eq!(work.batch.unwrap().steps[0].snapshot_tick, Tick(tick));
        assert_eq!(rc.submit_checksum(Tick(tick), 41), None);
        nc.apply(rc.take_progress().unwrap().unwrap());
        let report = nc.pop_reliable(a).unwrap();
        assert_eq!(Control::read(&report, &[]), Control::Checksum(tick, 41));
        na.receive_reliable(c, &report);
        assert!(na.pop_event().unwrap().is_none());
    }
    na.connection_lost(c);
    assert!(matches!(na.pop_event().unwrap(),Some(Event::Disconnected {client,..}) if client==c));
    nb.receive_reliable(a, &na.pop_reliable(b).unwrap());
    assert!(matches!(nb.pop_event().unwrap(),Some(Event::Disconnected {client,..}) if client==c));
    let membership = nb.pop_reliable(a).unwrap();
    assert_eq!(Control::read(&membership, &[]), Control::Report(2, 1));
    na.receive_reliable(b, &membership);
    nb.receive_reliable(a, &na.pop_reliable(b).unwrap());
    na.receive_reliable(b, &nb.pop_reliable(a).unwrap());
    let Some(Event::Desync(mismatch)) = na.pop_event().unwrap() else {
        panic!("C evicted A's result")
    };
    assert_eq!(
        mismatch,
        Desync {
            tick: Tick(1),
            first: (a, 41),
            second: (b, 42)
        }
    );
    assert!(na.pop_event().unwrap().is_none());

    // Snapshot two now has a different roster. Compare the survivors'
    // new evidence with each other, never with C's early report of 41.
    for (r, n, value) in [(&mut ra, &mut na, 51), (&mut rb, &mut nb, 52)] {
        let next = r
            .advance_tick(n.drain_updates(), || unreachable!())
            .unwrap();
        assert_eq!(
            next.batch.unwrap().steps[0].inputs.membership_changes,
            [ggrsx::MembershipChange::Left(c)]
        );
        assert_eq!(r.submit_checksum(Tick(2), value), None);
        n.apply(r.take_progress().unwrap().unwrap());
        assert!(n.pop_event().unwrap().is_none());
    }
    na.receive_reliable(b, &nb.pop_reliable(a).unwrap());
    let Some(Event::Desync(mismatch)) = na.pop_event().unwrap() else {
        panic!("missing new comparison")
    };
    assert_eq!(
        mismatch,
        Desync {
            tick: Tick(2),
            first: (a, 51),
            second: (b, 52)
        }
    );
    assert!(na.pop_event().unwrap().is_none());
}

#[test]
fn an_empty_attempt_can_flush_older_progress_without_repeating_reports() {
    let [a, b, _, _] = IDS;
    let options = Options {
        max_prediction: 0,
        checksum_interval: NonZeroU32::new(2),
        ..Options::default()
    };
    let (mut ra, mut na) = Rollback::<Controls>::online(a, a, [b], options).unwrap();
    let (mut rb, mut nb) = Rollback::<Controls>::online(b, a, [a], options).unwrap();
    ra.set_target_input_delay(3).unwrap();
    let first = ra.advance_tick([], Controls::default).unwrap();
    assert!(first.batch.is_none());
    na.apply(first.assignments.unwrap());
    nb.receive_datagram(Duration::ZERO, a, &na.pop_datagram().unwrap().bytes);

    // Deliberately postpone progress reads across four completed decisions.
    // `Network` receives the assignments but no completed simulation tick yet.
    for tick in 1..=5 {
        let work = rb
            .advance_tick(nb.drain_updates(), Controls::default)
            .unwrap();
        nb.apply(work.assignments.unwrap());
        if tick == 5 {
            assert!(work.batch.is_none());
        } else {
            let step = work.batch.unwrap().steps.pop().unwrap();
            assert_eq!(step.snapshot_tick, Tick(tick));
            if step.needs_checksum {
                assert_eq!(rb.submit_checksum(Tick(tick), u128::from(tick)), None);
            }
        }
        assert!(nb.pop_reliable(a).is_none());
    }
    assert_eq!(rb.confirmed_until(), Tick(4));
    assert_eq!(nb.network_stats(a).unwrap().unacked_inputs, 5);
    nb.handle_timeout(Duration::ZERO);
    let mut probed = false;
    while let Some(packet) = nb.pop_datagram() {
        if packet.bytes.starts_with(&[2, 2]) {
            let (_, _, _, tip): (u64, u32, Duration, Tick) =
                postcard::from_bytes(&packet.bytes).unwrap();
            assert_eq!(tip, Tick(0));
            probed = true;
        }
    }
    assert!(probed);
    nb.apply(rb.take_progress().unwrap().unwrap());
    assert!(rb.take_progress().unwrap().is_none());
    for tick in [2, 4] {
        let report = nb.pop_reliable(a).unwrap();
        assert_eq!(
            Control::read(&report, &[]),
            Control::Checksum(tick, u128::from(tick))
        );
        na.receive_reliable(b, &report);
        assert!(na.pop_event().unwrap().is_none());
    }
    assert!(nb.pop_reliable(a).is_none());

    // A's timer sends at simulation time zero despite its three delay
    // slots. B replies from the newly applied completed tip, not assignment 5.
    na.handle_timeout(Duration::ZERO);
    let ping = std::iter::from_fn(|| na.pop_datagram())
        .find(|p| p.bytes.starts_with(&[2, 2]))
        .unwrap();
    assert!(nb.receive_datagram(Duration::from_millis(10), a, &ping.bytes));
    let pong = nb.pop_datagram().unwrap();
    assert!(na.receive_datagram(Duration::from_millis(20), b, &pong.bytes));
    let stats = na.network_stats(b).unwrap();
    assert_eq!(stats.round_trip, Some(Duration::from_millis(20)));
    assert_eq!(stats.tick_advantage, -4.0);
    assert_eq!(na.tick_advantage(), -4.0);
    assert!(!na.receive_datagram(Duration::from_millis(21), b, &pong.bytes));
    assert_eq!(
        na.network_stats(b).unwrap().last_received,
        Some(Duration::from_millis(20))
    );
}
