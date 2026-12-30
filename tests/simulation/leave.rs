use super::{
    Transport,
    link::Control,
    mesh::Mesh,
    scenario::{IDS, Scenario},
};
use ggrsx::{Departure, SessionFailure, Tick};

// These tests deliberately contradict an announcement. Keep them separate
// from histories where every record and declaration comes from the same game.
fn reject(mesh: &mut Mesh, to: usize, bytes: &[u8]) {
    let net = &mut mesh.nodes[to].net;
    net.receive_reliable(IDS[1 - to], bytes);
    assert_eq!(
        net.pop_event().unwrap_err(),
        SessionFailure::InconsistentRecovery
    );
    assert!(net.drain_updates().next().is_none());
    assert!(net.pop_reliable(IDS[1 - to]).is_none());
}

fn prefix(host: u32, guest: u32) -> Mesh {
    let mut mesh = Mesh::new(Scenario::fixed(3, 8));
    for n in 0..host.max(guest) {
        for packet in mesh.turn(2) {
            if n < [host, guest][packet.dest] {
                mesh.receive(&packet);
            }
        }
    }
    mesh.remove(2, Departure::Left);
    mesh
}

#[test]
fn a_final_end_cannot_move_even_by_one_record() {
    for end in 0..=3 {
        // Ordinary fallback supplies a real delta at the first excluded tick.
        let mut donor = prefix(end, end + 1);
        let mut stop = donor.pop(0, 1).unwrap();
        donor.deliver(0, 1, &stop);
        let data = donor.pop(1, 0).unwrap();
        assert_eq!(data[0], 1);

        let mut ahead = prefix(end, end + 1);
        let final_flag = stop.len() - 3; // followed by Some(Tick(0))
        assert_eq!(&stop[final_flag..], &[0, 1, 0]);
        stop[final_flag] = 1;
        reject(&mut ahead, 1, &stop);

        let mut upload = prefix(end, end);
        upload.flush(0, 1);
        reject(&mut upload, 0, &data);

        let mut conflicts = vec![data];
        for other in [Some(end + 1), end.checked_sub(1)].into_iter().flatten() {
            conflicts.push(postcard::to_allocvec(&(3u32, IDS[2], 3u64, other)).unwrap());
        }
        for received in 0..end {
            // A commit can match the guest's current cursor and still
            // contradict the longer end it learned from Stop.
            let mut mesh = prefix(end, received);
            mesh.flush(0, 1);
            mesh.flush(1, 0);
            let short = postcard::to_allocvec(&(3u32, IDS[2], 3u64, received)).unwrap();
            reject(&mut mesh, 1, &short);
        }
        for received in 0..=end {
            for conflict in &conflicts {
                let mut mesh = prefix(end, received);
                mesh.flush(0, 1);
                mesh.flush(1, 0);
                for n in received..end {
                    assert_eq!(mesh.one(0, 1), Control::Data(2, n));
                    assert!(!mesh.nodes[1].produced[2].closed);
                }
                reject(&mut mesh, 1, conflict);
            }
        }
    }
}

#[test]
fn mismatched_claims_recover_the_accepted_prefix_without_waiting() {
    for claim in [0, 1, 3, u32::MAX] {
        let mut mesh = Mesh::new(Scenario::fixed(3, 8));
        for _ in 0..2 {
            for packet in mesh.turn(2) {
                mesh.receive(&packet);
            }
        }
        let leave = postcard::to_allocvec(&(5u32, claim)).unwrap();
        mesh.receive_claim(2, &leave, claim);
        assert_eq!(mesh.one(0, 1), Control::Stop(2, 2, Departure::Left, false));
        mesh.flush(1, 0);
        assert_eq!(mesh.one(0, 1), Control::Commit(2, 2));
        Transport::default().heal(&mut mesh);
    }
}

/// The first assignment covers ticks 0..4. Keep the report in the writer
/// for 400 ms while ticks and gameplay packets continue on their own clocks.
fn blocked_report(prediction: u32, removal: Option<Departure>) -> u64 {
    let mut settings = Scenario::fixed(3, prediction);
    for player in &mut settings.players {
        player.delay = 3;
        player.period_ms = 16;
    }
    let mut mesh = Mesh::new(settings);
    let mut transport = Transport::default();
    // Nobody sees a remote input on the first attempt. Lockstep must retry
    // tick zero at 16 ms; prediction already executed it at startup.
    let mut packets = Vec::new();
    for i in [2, 0, 1] {
        packets.extend(mesh.turn(i));
    }
    for packet in packets {
        mesh.receive(&packet);
    }
    if let Some(reason) = removal {
        mesh.remove(2, reason);
        mesh.flush(0, 1);
        transport.write(&mut mesh, 1, 0);
        let report = transport.writers.get_mut(&(1, 0)).unwrap();
        assert_eq!(Control::read(&report.bytes, &[]), Control::Report(2, 4));
        report.due = 400;
    }

    let mut first = None;
    // Finish all work at the checkpoint, including zero-duration batches
    // that complete in another scheduler step at the same timestamp.
    for checkpoint in [320, 432] {
        while mesh.time <= checkpoint {
            transport.step(&mut mesh, 64);
            if mesh.nodes[..2].iter().all(|node| node.game.committed > 4) {
                first.get_or_insert(mesh.time);
            }
        }
        if checkpoint == 320 {
            for node in &mesh.nodes[..2] {
                if matches!(removal, Some(Departure::Lost | Departure::Kicked)) {
                    assert_eq!(node.game.committed, 4);
                    assert_eq!(node.game.completed, 4 + prediction);
                } else {
                    assert_eq!(node.game.committed, 20 + u32::from(prediction != 0));
                }
            }
        }
    }
    transport.heal(&mut mesh);
    first.expect("neither survivor should still be blocked after Commit")
}

#[test]
fn both_survivors_confirm_on_schedule_before_the_writer_unblocks() {
    for prediction in [0, 8] {
        let ordinary = blocked_report(prediction, None);
        assert_eq!(ordinary, if prediction == 0 { 80 } else { 64 });
        assert_eq!(blocked_report(prediction, Some(Departure::Left)), ordinary);
        for reason in [Departure::Lost, Departure::Kicked] {
            assert!(blocked_report(prediction, Some(reason)) >= 400);
        }
    }
}

#[test]
fn leave_uses_applied_assignments_even_when_the_writer_never_sent_them() {
    for applied in [false, true] {
        let mut settings = Scenario::fixed(3, 8);
        settings.players[2].delay = 3;
        let mut mesh = Mesh::new(settings);
        for packet in mesh.turn(2) {
            mesh.receive(&packet);
        }
        mesh.issue(2);
        if applied {
            mesh.apply(2);
        }
        assert_eq!(mesh.nodes[2].game.assigned(), 5);
        assert_eq!(mesh.nodes[2].game.rollback.next_tick(), Tick(2));
        assert_eq!(mesh.nodes[2].incoming[0].ack, 0);
        mesh.remove(2, Departure::Left);
        assert!(mesh.nodes[2].net.pop_datagram().is_none());
        assert_eq!(
            mesh.one(0, 1),
            Control::Stop(2, 4, Departure::Left, !applied)
        );
        for node in &mesh.nodes[..2] {
            assert_eq!(node.produced[2].closed, !applied);
        }
        mesh.flush(1, 0);
        assert_eq!(mesh.one(0, 1), Control::Commit(2, 4));
        Transport::default().heal(&mut mesh);
    }
}

#[test]
fn a_second_stop_keeps_the_first_recovery_live_after_early_publication() {
    for reason in [Departure::Lost, Departure::Left] {
        for in_flight in [false, true] {
            let mut mesh = Mesh::new(Scenario::fixed(4, 8));
            for packet in mesh.turn(3) {
                mesh.receive(&packet);
            }

            // The authority seals both streams before either Stop is delivered.
            // Client 3 ends at 1, while client 2 has assigned nothing.
            mesh.remove(3, Departure::Left);
            mesh.remove(2, reason);
            assert_eq!(mesh.one(0, 1), Control::Stop(3, 1, Departure::Left, true));

            // The reverse link can still be blocked on the first report.
            let report = in_flight.then(|| mesh.pop(1, 0).unwrap());
            assert_eq!(
                mesh.one(0, 1),
                Control::Stop(2, 0, reason, reason == Departure::Left)
            );
            for node in &mesh.nodes[..2] {
                assert!(node.produced[3].closed);
                assert_eq!(node.produced[2].closed, reason == Departure::Left);
            }

            if let Some(bytes) = report {
                assert_eq!(mesh.deliver(1, 0, &bytes), Control::Report(3, 1));
            }
            mesh.flush(1, 0);
            mesh.flush(0, 1);
            assert!(mesh.nodes[1].committed(3) && mesh.nodes[1].committed(2));
            Transport::default().heal(&mut mesh);
        }
    }
}

#[test]
fn losing_an_early_publisher_does_not_restart_a_lagging_guests_repair() {
    let mut mesh = Mesh::new(Scenario::fixed(4, 8));
    for n in 0..3 {
        for packet in mesh.turn(3) {
            if packet.dest != 2 || n == 0 {
                mesh.receive(&packet);
            }
        }
    }
    for _ in 0..3 {
        mesh.turn(0);
    }
    mesh.issue(0);
    mesh.remove(3, Departure::Left);
    mesh.flush(0, 1);
    mesh.flush(0, 2);
    assert!(mesh.nodes[0].produced[3].closed && mesh.nodes[1].produced[3].closed);
    assert_eq!(mesh.nodes[0].game.rollback.inputs_known_until(), Tick(0));
    assert!(mesh.nodes[0].game.work.is_some());
    mesh.flush(2, 0);
    assert!(mesh.pop(0, 2).is_none());
    assert_eq!(mesh.one(1, 0), Control::Report(3, 3));
    assert_eq!(mesh.one(0, 2), Control::Data(3, 1));
    mesh.remove(1, Departure::Lost);
    mesh.finish(0);
    assert_eq!(mesh.nodes[0].game.settled, 0);
    assert_eq!(mesh.coverage.invalidated, 1);
    mesh.flush(0, 2);
    assert!(mesh.nodes[2].produced[3].closed);
    Transport::default().heal(&mut mesh);
    assert!(mesh.coverage.departure_corrections > 0);
    for i in [0, 2] {
        for n in 0..3 {
            assert!(mesh.nodes[i].game.shots.contains(&(IDS[3], n)));
        }
    }
}
