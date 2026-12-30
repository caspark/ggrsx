use super::{
    Transport,
    link::Control,
    mesh::Mesh,
    scenario::{IDS, Scenario},
};
use ggrsx::{Departure, Event, KickError, SessionFailure, Tick};
use hegel::{TestCase, generators as gs};

/// Six distinguishable commands, 1, 3, 5, 7, 9, 11. The authority goes
/// first, so it cannot confirm the last input until the next attempt.
#[test]
fn both_unequal_delivery_orders_keep_all_six_shots() {
    for slow in [0, 1] {
        let mut mesh = Mesh::new(Scenario::fixed(3, 8));
        for n in 0..6 {
            for i in [2, 0, 1] {
                for packet in mesh.turn(i) {
                    // Losing only the shortcut would leave the relay intact.
                    if packet.dest != slow || packet.run(2).is_none() || n < 2 {
                        mesh.receive(&packet);
                    }
                }
            }
        }
        assert_eq!(mesh.nodes[slow].game.committed, 2);
        assert_eq!(
            mesh.nodes[1 - slow].game.committed,
            if slow == 0 { 6 } else { 5 }
        );
        mesh.remove(2, Departure::Lost);
        mesh.flush(0, 1);
        mesh.flush(1, 0);
        mesh.flush(0, 1);
        assert_eq!(mesh.reference.ends[2], Some(6));
        assert_eq!(mesh.coverage.transferred, 4);
        Transport::default().heal(&mut mesh);
        for node in &mesh.nodes[..2] {
            for n in 0..6 {
                assert!(node.game.shots.contains(&(IDS[2], n)));
            }
            assert!(!node.game.shots.contains(&(IDS[2], 6)));
        }
    }
}

#[test]
fn the_press_can_arrive_after_the_authority_loses_the_route() {
    let mut mesh = Mesh::new(Scenario::fixed(3, 1));
    let press = mesh.turn(2);
    mesh.remove(2, Departure::Lost);
    for packet in mesh.turn(0) {
        mesh.receive(&packet);
    }
    for packet in press {
        mesh.receive(&packet);
    }
    for packet in mesh.turn(1) {
        if packet.dest == 0 {
            mesh.receive(&packet);
        }
    }
    assert_eq!(mesh.nodes[1].game.committed, 1);
    assert_eq!(mesh.nodes[0].game.committed, 0);
    mesh.turn(0);
    assert_eq!(mesh.nodes[0].game.completed, 1);
    assert!(mesh.nodes[0].game.rollback.waiting_for_input(IDS[2]));
    mesh.flush(0, 1);
    mesh.flush(1, 0);
    mesh.flush(0, 1);
    assert_eq!(mesh.reference.ends[2], Some(1));
    Transport::default().heal(&mut mesh);
    assert!(mesh.nodes[0].game.shots.contains(&(IDS[2], 0)));
}

#[test]
fn a_busy_replay_and_a_frozen_receiver_are_not_part_of_the_quorum() {
    let mut settings = Scenario::fixed(3, 8);
    settings.interval = 1;
    for player in &mut settings.players {
        player.replay = 12;
        player.verify = true;
    }
    let mut mesh = Mesh::new(settings);
    mesh.turn(0);
    mesh.issue(0);
    mesh.apply(0);
    assert_eq!(mesh.nodes[0].clock, 1);
    assert_eq!(mesh.nodes[0].game.rollback.next_tick(), Tick(2));
    assert!(mesh.nodes[0].game.work.is_some());
    for packet in mesh.turn(2) {
        if packet.dest == 1 {
            mesh.receive(&packet);
        }
    }
    mesh.remove(2, Departure::Kicked);
    for _ in 0..5 {
        mesh.time += 250;
        mesh.timer(0);
        let packets = mesh.packets(0);
        assert!(!packets.is_empty());
        assert!(packets.iter().all(|p| p.dest == 1));
    }
    mesh.flush(0, 1);
    mesh.flush(1, 0);
    mesh.flush(0, 1);
    assert_eq!(mesh.nodes[1].game.sampled, 0);
    assert_eq!(mesh.reference.ends[2], Some(1));
    assert!(mesh.nodes[0].published[2].closed && mesh.nodes[1].published[2].closed);
    assert_eq!(mesh.nodes[0].game.rollback.inputs_known_until(), Tick(0));
    mesh.finish(0);
    assert_eq!(mesh.nodes[0].game.settled, 0);
    assert_eq!(mesh.nodes[0].clock, 1);
    mesh.apply(0);
    assert_eq!(mesh.nodes[0].clock, 2);
    assert_eq!(mesh.coverage.invalidated, 1);
    Transport::default().heal(&mut mesh);
    assert!(mesh.coverage.departure_corrections > 0);
    assert_eq!(mesh.nodes[0].net.pop_reliable(IDS[2]).unwrap(), [6]);
}

// The faster receiver can hold 510 more compressed inputs than the slower
// one. Its predecessor may have been evicted. Shift the gap past tick zero
// so the lagging decoder must use its own last accepted basis.
fn missing_suffix(slow: usize, base: u32, missing: u32, reason: Departure) {
    let mut settings = Scenario::fixed(3, 127);
    for player in &mut settings.players {
        player.delay = 127;
    }
    let mut mesh = Mesh::new(settings);
    // Beyond the opening, shortcuts repeat only two records. Grow delay
    // one tick at a time so a guest donor can receive all 510 records
    // while Alice hears nothing from C.
    let ramp = 127.min(missing / 2);
    let script = &mut mesh.reference.scripts[2];
    for (n, sample) in script.samples.iter_mut().enumerate() {
        sample.target = (n as u32 + 1).saturating_sub(base).min(ramp);
    }
    script.plan();
    let mut late = None;
    let mut held = false;
    for _ in 0..base + missing - ramp {
        for i in [0, 1, 2] {
            for packet in mesh.turn(i) {
                if packet.dest == slow
                    && let Some((start, end, _)) = packet.run(2)
                    && end > base
                {
                    if start > base && end <= base + 128 && !held {
                        mesh.receive(&packet);
                        held = true;
                    } else if start <= base && late.is_none() {
                        late = Some(packet);
                    }
                } else {
                    mesh.receive(&packet);
                }
            }
        }
    }
    let end = base + missing;
    assert!(held && late.is_some());
    assert_eq!(mesh.nodes[slow].incoming[2].until, base);
    assert_eq!(mesh.nodes[1 - slow].incoming[2].until, end);
    if missing == 510 {
        assert_eq!(mesh.nodes[2].game.assigned(), base + 510);
        if slow == 0 {
            assert_eq!(mesh.nodes[2].incoming[0].ack, base);
            assert_eq!(mesh.coverage.backlog, 510);
        } else {
            assert_eq!(mesh.possession[1][2], base);
        }
    }
    mesh.remove(2, reason);
    mesh.flush(0, 1);
    mesh.receive(&late.unwrap());
    assert_eq!(mesh.nodes[slow].incoming[2].until, base);
    mesh.flush(1, 0);
    mesh.flush(0, 1);
    assert_eq!(mesh.reference.ends[2], Some(end));
    assert_eq!(mesh.coverage.transferred, end - base);
    Transport::default().heal(&mut mesh);
}

#[test]
fn oldest_donor_record_after_full_window_and_shift() {
    for slow in [0, 1] {
        for base in [0, 1, 127] {
            for reason in [Departure::Lost, Departure::Left] {
                missing_suffix(slow, base, 510, reason);
            }
        }
    }
}

#[hegel::test]
fn repairs_cross_packet_and_history_boundaries(tc: TestCase) {
    let slow = usize::from(tc.draw(gs::booleans()));
    let base = tc.draw(gs::integers::<u32>().max_value(127));
    let missing = tc.draw(gs::integers::<u32>().min_value(128).max_value(510));
    let reason = if tc.draw(gs::booleans()) {
        Departure::Left
    } else {
        Departure::Lost
    };
    missing_suffix(slow, base, missing, reason);
    tc.event(if slow == 0 {
        "guest upload"
    } else {
        "authority download"
    });
    tc.event_value("records transferred", missing.into());
    tc.event_value("first missing tick", base.into());
}

/// D's farthest witness is B. C can independently supply a shorter prefix.
/// A must keep everything already received from B, even without a report.
fn lose_supplier(count: u32, copied: u32, other: u32, report: bool, forwarded: u32) {
    let mut mesh = Mesh::new(Scenario::fixed(4, 8));
    for n in 0..count {
        for packet in mesh.turn(3) {
            if packet.dest == 1 || (packet.dest == 2 && n < other) {
                mesh.receive(&packet);
            }
        }
        for packet in mesh.turn(0) {
            if packet.dest == 2 {
                mesh.receive(&packet);
            }
        }
        for packet in mesh.turn(2) {
            if packet.dest == 0 {
                mesh.receive(&packet);
            }
        }
    }
    assert_eq!(mesh.nodes[1].incoming[3].until, count);
    assert_eq!(mesh.nodes[2].incoming[3].until, other);
    assert_eq!(mesh.nodes[0].incoming[3].until, 0);
    mesh.remove(3, Departure::Lost);
    mesh.flush(0, 1);
    mesh.flush(0, 2);
    for n in 0..copied {
        assert_eq!(mesh.one(1, 0), Control::Data(3, n));
    }
    assert_eq!(mesh.nodes[0].incoming[3].until, copied);
    if report {
        assert_eq!(mesh.one(1, 0), Control::Report(3, count));
        mesh.flush(2, 0);
        assert_eq!(mesh.reference.ends[3], Some(count));
        for n in 0..forwarded {
            let message = mesh.one(0, 2);
            if n < count - other {
                assert_eq!(message, Control::Data(3, other + n));
            } else {
                assert_eq!(message, Control::Commit(3, count));
            }
        }
        if forwarded > count - other {
            mesh.turn(2);
            assert!(mesh.nodes[2].published[3].closed);
            // B has sent C no gameplay at all. A commit at the limit
            // still corrects D's shots, but cannot buy a ninth prediction.
            assert_eq!(mesh.nodes[2].game.completed, (count + 1).min(8));
            assert_eq!(
                mesh.nodes[2].game.rollback.waiting_for_input(IDS[1]),
                count >= 7
            );
            assert_eq!(mesh.nodes[2].game.sampled, count + 1);
        }
    } else {
        assert_eq!(mesh.reference.ends[3], None);
    }

    let stale = mesh.pop(1, 0);
    mesh.remove(1, Departure::Lost);
    if let Some(bytes) = stale {
        // Even a transport which mistakenly hands off the next frame after
        // EOF must not be able to extend B's contribution.
        mesh.nodes[0].net.receive_reliable(IDS[1], &bytes);
        mesh.check(0);
    }
    mesh.flush(0, 2);
    mesh.flush(2, 0);
    mesh.flush(0, 2);
    assert_eq!(mesh.reference.ends[1], Some(0));
    assert_eq!(mesh.reference.ends[3], Some(copied.max(other)));
    Transport::default().heal(&mut mesh);
    for i in [0, 2] {
        for n in 0..count {
            assert_eq!(
                mesh.nodes[i].game.shots.contains(&(IDS[3], n)),
                n < copied.max(other)
            );
        }
    }
}

#[hegel::test]
fn partial_and_overlapping_uploads_survive_loss(tc: TestCase) {
    let total = tc.draw(gs::integers::<u32>().min_value(1).max_value(8));
    let other = tc.draw(gs::integers::<u32>().max_value(total));
    let report = tc.draw(gs::booleans());
    let copied = if report {
        total
    } else {
        tc.draw(gs::integers::<u32>().max_value(total))
    };
    let forwarded = if report {
        tc.draw(gs::integers::<u32>().max_value(1 + total - other))
    } else {
        0
    };
    lose_supplier(total, copied, other, report, forwarded);
    if copied > 0 && other > 0 {
        tc.event("overlapping donors");
    }
    if !report && copied > other {
        tc.event("retained records from unreported upload");
    }
    if report && forwarded > 0 && forwarded < total - other {
        tc.event("loss during download");
    }
    if forwarded > total - other {
        tc.event("second loss after survivor consumed commit");
    }
}

#[test]
fn no_restart_when_a_supplier_disappears() {
    lose_supplier(8, 8, 0, true, 9);
    for (copied, other) in [(0, 0), (2, 0), (2, 3), (4, 3), (5, 0)] {
        lose_supplier(5, copied, other, false, 0);
    }
    for forwarded in [0, 1, 4, 5, 6] {
        lose_supplier(5, 5, 0, true, forwarded);
    }
}

#[test]
fn crossed_suppliers_and_effective_order() {
    for prediction in [0, 8] {
        for (early, late) in [(2, 3), (3, 2)] {
            // Deliver five records either as a single initial delay fill
            // or five successive shots while the other workers are paused.
            for samples in [1, 5] {
                let mut settings = Scenario::fixed(4, prediction);
                if samples == 1 {
                    settings.players[early].delay = 4;
                } else {
                    settings.players[early].prediction = 8;
                }
                settings.players[late].delay = 1;
                let mut mesh = Mesh::new(settings);
                for _ in 0..samples {
                    for packet in mesh.turn(early) {
                        if packet.dest == 1 {
                            mesh.receive(&packet);
                        }
                    }
                }
                let delayed = mesh.turn(late);
                for packet in mesh.turn(0) {
                    if packet.dest == 1 {
                        mesh.receive(&packet);
                    }
                }
                for packet in mesh.turn(1) {
                    if packet.dest == 0 {
                        mesh.receive(&packet);
                    }
                }
                mesh.remove(early, Departure::Left);
                mesh.flush(0, 1);
                let first = mesh.pop(1, 0).unwrap();
                assert!(!mesh.nodes[1].published[early].closed);
                assert!(mesh.nodes[1].net.network_stats(IDS[late]).is_some());
                for packet in delayed {
                    if packet.dest == 0 {
                        mesh.receive(&packet);
                    }
                }
                mesh.remove(late, Departure::Kicked);
                mesh.flush(0, 1);
                mesh.deliver(1, 0, &first);
                mesh.flush(1, 0);
                mesh.flush(0, 1);
                assert_eq!(mesh.reference.ends[early], Some(5));
                assert_eq!(mesh.reference.ends[late], Some(2));
                assert_eq!(mesh.coverage.transferred, 7);
                assert_eq!(mesh.nodes[0].game.sampled, 1);
                Transport::default().heal(&mut mesh);
                for node in &mesh.nodes[..2] {
                    assert!(
                        node.game.shots.contains(&(IDS[early], 0))
                            && node.game.shots.contains(&(IDS[late], 0))
                    );
                }
            }
        }
    }
}

#[test]
fn simultaneous_zero_ends_and_solo_authority() {
    for prediction in [0, 8] {
        let mut mesh = Mesh::new(Scenario::fixed(4, prediction));
        mesh.turn(0);
        mesh.remove(2, Departure::Lost);
        mesh.remove(1, Departure::Kicked);
        mesh.remove(3, Departure::Left);
        assert_eq!(mesh.reference.ends, [None, Some(0), Some(0), Some(0)]);
        Transport::default().heal(&mut mesh);
        assert_eq!(mesh.nodes[0].net.next_timeout(), None);
        assert!(mesh.nodes[0].game.shots.contains(&(IDS[0], 95)));
        if prediction != 0 {
            assert!(mesh.coverage.departure_corrections > 0);
        }
    }
}

#[test]
fn authority_loss_preempts_queued_departures_and_in_flight_work() {
    let mut mesh = Mesh::new(Scenario::fixed(3, 8));
    mesh.issue(1);
    assert!(mesh.nodes[1].game.work.is_some());
    mesh.remove(2, Departure::Lost);
    let stop = mesh.pop(0, 1).unwrap();
    let guest = &mut mesh.nodes[1];
    guest.net.receive_reliable(IDS[0], &stop);
    guest.net.connection_lost(IDS[0]);
    assert_eq!(
        guest.net.pop_event().unwrap_err(),
        SessionFailure::AuthorityLost
    );
    guest
        .net
        .apply(guest.game.outbox.pop_front().unwrap().update);
    guest.net.leave();
    assert_eq!(
        guest.net.pop_event().unwrap_err(),
        SessionFailure::AuthorityLost
    );
    assert_eq!(
        guest.net.kick(IDS[2]),
        Err(KickError::SessionFailed(SessionFailure::AuthorityLost))
    );
    assert!(guest.net.pop_datagram().is_none() && guest.net.pop_reliable(IDS[0]).is_none());
    assert_eq!(guest.net.next_timeout(), None);
    assert_eq!(guest.game.completed, 0);
}

#[test]
fn guest_silence_does_not_change_membership() {
    let mut mesh = Mesh::new(Scenario::fixed(3, 0));
    mesh.timer(1);
    mesh.time = 60_000;
    mesh.timer(1);
    for id in [0, 2] {
        assert_eq!(
            mesh.nodes[1]
                .net
                .network_stats(IDS[id])
                .unwrap()
                .last_received,
            None
        );
    }
    assert!(mesh.pop(1, 0).is_none());
    for packet in mesh.turn(2) {
        if packet.dest == 1 {
            mesh.receive(&packet);
        }
    }
    let guest = &mesh.nodes[1];
    assert_eq!(
        guest.net.network_stats(IDS[2]).unwrap().last_received,
        Some(guest.now(mesh.time))
    );
    assert_eq!(guest.net.network_stats(IDS[0]).unwrap().last_received, None);
}

#[test]
fn first_reason_wins_even_with_a_leave_in_flight() {
    for reason in [Departure::Lost, Departure::Kicked, Departure::Left] {
        let mut mesh = Mesh::new(Scenario::fixed(3, 0));
        let pending = if reason != Departure::Left {
            let guest = &mut mesh.nodes[2].net;
            guest.leave();
            guest.leave();
            assert!(guest.pop_event().unwrap().is_none());
            assert!(guest.next_timeout().is_none());
            let bytes = guest.pop_reliable(IDS[0]).unwrap();
            assert_eq!(Control::read(&bytes, &[]), Control::Leave(0));
            assert!(guest.pop_reliable(IDS[0]).is_none());
            Some(bytes)
        } else {
            None
        };
        mesh.remove(2, reason);
        let host = &mut mesh.nodes[0].net;
        if let Some(bytes) = pending {
            host.receive_reliable(IDS[2], &bytes);
        }
        assert_eq!(host.kick(IDS[2]), Err(KickError::NotActiveGuest(IDS[2])));
        host.connection_lost(IDS[2]);
        host.connection_lost(IDS[2]);
        mesh.check(0);
        Transport::default().heal(&mut mesh);
        assert_eq!(mesh.coverage.departures, 2);
    }
}

#[test]
fn terminal_only_writers_survive_authority_end() {
    let mut mesh = Mesh::new(Scenario::fixed(4, 8));
    assert_eq!(mesh.nodes[1].net.kick(IDS[2]), Err(KickError::NotAuthority));
    for id in [IDS[0], ggrsx::ClientId(1000)] {
        assert_eq!(
            mesh.nodes[0].net.kick(id),
            Err(KickError::NotActiveGuest(id))
        );
    }
    mesh.issue(0);
    mesh.remove(3, Departure::Kicked);
    mesh.nodes[0].net.leave();
    assert!(matches!(
        mesh.nodes[0].net.pop_event().unwrap(),
        Some(Event::SessionEnded)
    ));
    for (i, &id) in IDS.iter().enumerate().skip(1) {
        let bytes = mesh.nodes[0].net.pop_reliable(id).unwrap();
        assert_eq!(bytes, [if i == 3 { 6 } else { 7 }]);
        let guest = &mut mesh.nodes[i].net;
        guest.receive_reliable(IDS[0], &bytes);
        guest.connection_lost(IDS[0]);
        let event = guest.pop_event().unwrap().unwrap();
        if i == 3 {
            assert!(matches!(event, Event::Kicked));
        } else {
            assert!(matches!(event, Event::SessionEnded));
        }
    }
    let late = mesh.nodes[0].game.outbox.pop_front().unwrap();
    mesh.nodes[0].net.apply(late.update);
    for node in &mut mesh.nodes {
        assert!(node.net.pop_event().unwrap().is_none());
        assert!(node.net.pop_datagram().is_none());
        assert!(node.net.next_timeout().is_none());
        for id in IDS {
            assert!(node.net.pop_reliable(id).is_none());
        }
    }
}

#[hegel::test]
fn a_blocked_leave_crosses_a_second_removal(tc: TestCase) {
    let settings = Scenario::draw(&tc, 4);
    let queued = tc.draw(gs::booleans());
    let guest = tc.draw(gs::integers::<usize>().min_value(1).max_value(3));
    let other = 1 + guest % 3;
    let survivor = 1 + other % 3;
    // Warm up with the regular fault scheduler. Give the blocked link one
    // extra slot so a terminal write can queue behind an older checksum.
    let mut transport = Transport::default();
    let mut mesh = Mesh::new(settings.clone());
    let warmup = tc.draw(gs::integers::<u64>().max_value(settings.heal_ms / 2));
    while mesh.time < warmup {
        transport.step(&mut mesh, 512);
    }
    if mesh.nodes[0].game.work.is_some() {
        tc.event("authority busy at departure");
    }
    let pending = transport.writers.remove(&(guest, 0));
    mesh.nodes[guest].net.leave();
    assert!(mesh.nodes[guest].net.pop_event().unwrap().is_none());
    let handed_off = (!queued).then(|| mesh.nodes[guest].net.pop_reliable(IDS[0]).unwrap());
    mesh.remove(other, Departure::Kicked);
    let stop = mesh.pop(0, guest).unwrap();
    mesh.nodes[guest].net.receive_reliable(IDS[0], &stop);
    assert!(mesh.nodes[guest].net.pop_event().unwrap().is_none());
    assert!(mesh.nodes[guest].net.next_timeout().is_none());
    let leave = handed_off.unwrap_or_else(|| mesh.nodes[guest].net.pop_reliable(IDS[0]).unwrap());
    assert_eq!(
        Control::read(&leave, &[]),
        Control::Leave(mesh.nodes[guest].assigned)
    );
    assert!(mesh.nodes[guest].net.pop_reliable(IDS[0]).is_none());
    // Preserve the order of the older checksum and the terminal notice.
    if let Some(write) = pending {
        mesh.time = mesh.time.max(write.due);
        mesh.deliver(guest, 0, &write.bytes);
    }
    mesh.receive_leave(guest, &leave);
    assert!(mesh.nodes[0].sealed[guest].is_some());
    tc.event(if mesh.nodes[0].produced[guest].closed {
        "authority published before report"
    } else {
        "leave needed ordinary recovery"
    });
    // The scheduler must visit every outstanding arrival in order. The
    // terminal writer above may have advanced time while the game was paused.
    mesh.settings.heal_ms = mesh.time;
    transport.resume_at(mesh.time);
    transport.heal(&mut mesh);
    assert_eq!(mesh.nodes[survivor].closed, mesh.nodes[0].closed);
    tc.event(if queued {
        "Stop overtook queued Leave"
    } else {
        "Stop overtook in-flight Leave"
    });
}

#[test]
fn neither_a_blocked_kick_nor_a_retired_recipient_constrains_survivors() {
    let mut mesh = Mesh::new(Scenario::fixed(3, 8));
    let sent = mesh.turn(2);
    mesh.remove(2, Departure::Kicked);
    // B can still accept a direct gameplay packet until Stop arrives.
    // A must ignore the same tick, then recover it via the surviving donor.
    for packet in &sent {
        mesh.receive(packet);
    }
    assert_eq!(mesh.nodes[0].incoming[2].until, 0);
    assert_eq!(mesh.nodes[1].incoming[2].until, 1);
    mesh.flush(0, 1);
    mesh.flush(1, 0);
    mesh.flush(0, 1);
    assert_eq!(mesh.reference.ends[2], Some(1));
    let mut transport = Transport::default();
    while !transport.drained(&mesh, 520) {
        transport.step(&mut mesh, 520);
    }
    for node in &mesh.nodes[..2] {
        assert!(node.game.committed > 510);
        assert!(node.game.shots.contains(&(IDS[2], 0)));
        assert!(node.net.network_stats(IDS[2]).is_none());
    }
    let terminal = mesh.nodes[0].net.pop_reliable(IDS[2]).unwrap();
    mesh.nodes[2].net.receive_reliable(IDS[0], &terminal);
    assert!(matches!(
        mesh.nodes[2].net.pop_event().unwrap(),
        Some(Event::Kicked)
    ));
    assert!(mesh.nodes[0].net.pop_reliable(IDS[2]).is_none());
    transport.heal(&mut mesh);
}

#[test]
fn a_truncated_ordered_upload_is_terminal_before_any_publication() {
    let mut mesh = Mesh::new(Scenario::fixed(3, 8));
    for packet in mesh.turn(2) {
        if packet.dest == 1 {
            mesh.receive(&packet);
        }
    }
    mesh.remove(2, Departure::Lost);
    mesh.flush(0, 1);
    let mut data = mesh.pop(1, 0).unwrap();
    assert_eq!(data[0], 1);
    data.pop();

    let host = &mut mesh.nodes[0].net;
    host.receive_reliable(IDS[1], &data);
    let expected = SessionFailure::InvalidControl(IDS[1]);
    assert_eq!(host.pop_event().unwrap_err(), expected);
    host.connection_lost(IDS[1]);
    assert_eq!(host.pop_event().unwrap_err(), expected);
    assert!(host.drain_updates().next().is_none());
    assert!(host.pop_reliable(IDS[1]).is_none());
    assert!(host.pop_datagram().is_none());
    assert_eq!(host.next_timeout(), None);
}
