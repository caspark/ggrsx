//! Compare every survivor's confirmed controls with the actual inputs that
//! left the sender, not with another survivor's guesses.

use super::{model::Controls, scenario::IDS};
use ggrsx::{
    AdvanceError, ClientId, ClientInput, Event, MembershipChange, Options, Session, SessionFailure,
    Tick, TickInputs,
};
use hegel::{TestCase, generators as gs};
use std::time::Duration;

fn sessions<const N: usize>(ids: [ClientId; N], options: Options) -> [Session<Controls>; N] {
    ids.map(|id| {
        Session::new(
            id,
            ids[0],
            ids.into_iter().filter(|&peer| peer != id),
            options,
        )
        .unwrap()
    })
}

fn deliver(
    from: &mut Session<Controls>,
    source: ClientId,
    to: &mut Session<Controls>,
    dest: ClientId,
) -> usize {
    let mut count = 0;
    while let Some(bytes) = from.pop_reliable(dest) {
        assert!(bytes.len() <= 65535);
        to.receive_reliable(source, &bytes);
        count += 1;
        assert!(count <= 512);
    }
    count
}

fn freeze(session: &mut Session<Controls>) {
    assert!(session.recovering());
    let before = (session.next_tick(), session.confirmed_until());
    assert!(
        session
            .advance_tick(|| panic!("sampled controls while frozen"))
            .unwrap()
            .is_none()
    );
    assert_eq!(before, (session.next_tick(), session.confirmed_until()));
}

fn send_to(
    from: &mut Session<Controls>,
    source: ClientId,
    to: &mut Session<Controls>,
    dest: ClientId,
) {
    while let Some(packet) = from.pop_datagram() {
        if packet.destination == dest {
            to.receive_datagram(Duration::ZERO, source, &packet.bytes);
        }
    }
}

// The short schedules below start with a few distinct inputs, then both
// survivors send neutral controls. Check every corrected and fresh step past
// a full resend window, not just the first batch after recovery.
fn resume(
    [host, guest]: [&mut Session<Controls>; 2],
    guest_id: ClientId,
    expected: impl Fn(u32) -> TickInputs<Controls>,
) {
    let a = IDS[0];
    let goal = Tick(host.next_tick().max(guest.next_tick()).0 + 129);
    // In lockstep the first call samples and the second can advance.
    for _ in 0..2 * (goal.0 + 1) {
        if host.confirmed_until() >= goal && guest.confirmed_until() >= goal {
            break;
        }
        for session in [&mut *host, &mut *guest] {
            assert!(!session.recovering());
            if let Some(batch) = session.advance_tick(Controls::default).unwrap() {
                for step in batch.steps {
                    assert_eq!(step.inputs, expected(step.snapshot_tick.0 - 1));
                    if step.needs_checksum {
                        session.submit_checksum(step.snapshot_tick, 0);
                    }
                }
            }
        }
        send_to(host, a, guest, guest_id);
        send_to(guest, guest_id, host, a);
        deliver(guest, guest_id, host, a);
        deliver(host, a, guest, guest_id);
    }
    for session in [host, guest] {
        assert!(session.confirmed_until() >= goal);
        while let Some(event) = session.pop_event().unwrap() {
            assert!(matches!(event, Event::Disconnected(_)));
        }
    }
}

fn expected(roster: &[(ClientId, Controls)], left: &[ClientId]) -> TickInputs<Controls> {
    TickInputs {
        clients: roster
            .iter()
            .map(|(client, input)| ClientInput {
                client: *client,
                input: input.clone(),
            })
            .collect(),
        membership_changes: left.iter().copied().map(MembershipChange::Left).collect(),
    }
}

fn numbered(number: u32) -> Controls {
    Controls {
        number,
        ..Controls::default()
    }
}

#[test]
fn both_survivors_keep_the_six_distinct_inputs() {
    for lagging in 0..2 {
        recover_prefix(6, 2, lagging, 0);
    }
}

#[test]
fn even_the_oldest_delta_in_the_recovery_window_is_available() {
    for lagging in 0..2 {
        for base in [0, 1, 127] {
            recover_prefix(base + 128, base, lagging, 127);
        }
    }
}

#[hegel::test]
fn missing_inputs_arrive_before_the_commit(tc: TestCase) {
    let count = tc.draw(gs::integers::<u32>().min_value(1).max_value(128));
    let missing = tc.draw(gs::integers::<u32>().min_value(1).max_value(count));
    let lagging = usize::from(tc.draw(gs::booleans()));
    let delay = tc.draw(gs::integers::<u32>().max_value(127));
    recover_prefix(count, count - missing, lagging, delay);
}

fn recover_prefix(count: u32, received: u32, lagging: usize, delay: u32) {
    let [a, b, c] = IDS;
    let [mut first, mut second, mut leaving] = sessions(
        IDS,
        Options {
            max_prediction: 127,
            target_bytes: 64,
            ..Default::default()
        },
    );
    let command = |n| Controls {
        number: 2 * n + 1,
        shot: Some(n),
        held: n % 2 == 0,
    };
    let mut late = None;
    let mut held = false;
    let mut survivors = [&mut first, &mut second];
    for observer in &mut survivors {
        observer.set_target_input_delay(delay).unwrap();
    }

    // Deliver each of C's inputs only to the selected recipients. Keep the
    // other links healthy so the faster machine can actually confirm them.
    for n in 0..count {
        leaving.advance_tick(|| command(n)).unwrap().unwrap();
        while let Some(packet) = leaving.pop_datagram() {
            let dest = usize::from(packet.destination == b);
            if dest != lagging
                || n < received
                || matches!(
                    super::link::Message::read(&packet.bytes),
                    super::link::Message::Receipt(_)
                )
            {
                survivors[dest].receive_datagram(Duration::ZERO, c, &packet.bytes);
            } else if let super::link::Message::Inputs { start, .. } =
                super::link::Message::read(&packet.bytes)
            {
                if start > received {
                    // Buffer a real later packet with a missing predecessor.
                    survivors[dest].receive_datagram(Duration::ZERO, c, &packet.bytes);
                    held = true;
                } else if late.is_none() {
                    late = Some(packet.bytes);
                }
            }
        }
        for i in 0..2 {
            survivors[i].advance_tick(Controls::default).unwrap();
            while let Some(packet) = survivors[i].pop_datagram() {
                if packet.destination == c {
                    leaving.receive_datagram(Duration::ZERO, IDS[i], &packet.bytes);
                } else {
                    survivors[1 - i].receive_datagram(Duration::ZERO, IDS[i], &packet.bytes);
                }
            }
        }
    }
    if count - received == 128 {
        assert!(held, "did not exercise a buffered suffix");
    }
    let far = 1 - lagging;
    // Even if A sampled before B, this last call can confirm tick count-1.
    survivors[far].advance_tick(Controls::default).unwrap();
    assert_eq!(survivors[far].confirmed_until(), Tick(count));
    assert!(survivors[lagging].confirmed_until() <= Tick(received));
    let floor = survivors[lagging].confirmed_until();
    let tip = survivors[lagging].next_tick();

    first.connection_lost(c);
    assert_eq!(deliver(&mut first, a, &mut second, b), 1);
    freeze(&mut first);
    freeze(&mut second);
    // The missing predecessor arrives after both receivers froze. It cannot
    // fill the gap or consume the pending suffix ahead of reliable Data.
    let slow = if lagging == 0 {
        &mut first
    } else {
        &mut second
    };
    slow.receive_datagram(Duration::ZERO, c, &late.unwrap());
    assert_eq!(deliver(&mut second, b, &mut first, a), 2);
    if lagging == 0 {
        assert_eq!(deliver(&mut first, a, &mut second, b), 1);
        assert!(first.recovering());
        assert_eq!(
            deliver(&mut second, b, &mut first, a),
            (count - received) as usize
        );
    }
    let messages = deliver(&mut first, a, &mut second, b);
    assert_eq!(
        messages,
        1 + if lagging == 1 {
            (count - received) as usize
        } else {
            0
        }
    );

    for session in [&mut first, &mut second] {
        assert!(!session.recovering());
        assert!(matches!(session.pop_event().unwrap(), Some(Event::Disconnected(id)) if id == c));
        assert!(session.pop_event().unwrap().is_none());
    }
    let behind = if lagging == 0 {
        &mut first
    } else {
        &mut second
    };
    if tip > Tick(received) {
        let batch = behind.advance_tick(Controls::default).unwrap().unwrap();
        assert!(batch.start >= floor && batch.start <= Tick(received));
        for step in batch.steps {
            let tick = step.snapshot_tick.0 - 1;
            if tick < count {
                assert_eq!(step.inputs.clients[2].input, command(tick));
            } else {
                assert_eq!(step.inputs.membership_changes, [MembershipChange::Left(c)]);
            }
        }
    }
    resume([&mut first, &mut second], b, |n| {
        let mut roster = vec![(b, numbered(0)), (a, numbered(0))];
        if n < count {
            roster.push((c, command(n)));
        }
        expected(&roster, (n == count).then_some(c).as_slice())
    });
}

#[test]
fn authority_loss_preempts_pending_effects_and_stays_terminal() {
    let [a, b, c] = IDS;
    let [mut host, mut guest, _] = sessions(IDS, Options::default());
    let batch = guest.advance_tick(Controls::default).unwrap().unwrap();
    host.connection_lost(c);
    deliver(&mut host, a, &mut guest, b);
    assert!(guest.recovering());
    guest.connection_lost(a);
    assert_eq!(
        guest.pop_event().unwrap_err(),
        SessionFailure::AuthorityLost
    );
    guest.submit_checksum(batch.steps[0].snapshot_tick, 1);
    assert_eq!(
        guest.pop_event().unwrap_err(),
        SessionFailure::AuthorityLost
    );
    assert!(guest.pop_datagram().is_none());
    assert!(guest.pop_reliable(a).is_none());
    assert_eq!(guest.next_timeout(), None);
    assert!(guest.advance_tick(|| unreachable!()).is_err());
}

#[test]
fn a_missing_route_does_not_remove_either_endpoint() {
    let [a, b, c] = IDS;
    let [mut host, mut guest, mut third] = sessions(IDS, Options::default());
    guest.handle_timeout(Duration::ZERO);
    guest.handle_timeout(Duration::from_secs(6));
    deliver(&mut guest, b, &mut host, a);
    for expected in [a, c] {
        assert!(
            matches!(host.pop_event().unwrap(), Some(Event::LinkChanged { reporter, peer, degraded: true }) if reporter == b && peer == expected)
        );
    }
    assert!(!host.recovering());
    assert!(guest.network_stats(c).is_some());
    third.advance_tick(Controls::default).unwrap();
    while let Some(packet) = third.pop_datagram() {
        if packet.destination == b {
            guest.receive_datagram(Duration::from_secs(7), c, &packet.bytes);
        }
    }
    deliver(&mut guest, b, &mut host, a);
    assert!(
        matches!(host.pop_event().unwrap(), Some(Event::LinkChanged { reporter, peer, degraded: false }) if reporter == b && peer == c)
    );
}

#[test]
fn simultaneous_losses_correct_both_predictions_in_id_order() {
    let [a, b, c] = IDS;
    let [mut host, _, _] = sessions(IDS, Options::default());
    let original = host.advance_tick(Controls::default).unwrap().unwrap();
    assert_eq!(original.steps[0].inputs.clients.len(), 3);
    host.connection_lost(c);
    host.connection_lost(b);
    freeze(&mut host);
    assert_eq!(host.next_timeout(), None);
    let corrected = host.advance_tick(Controls::default).unwrap().unwrap();
    assert_eq!(corrected.start, Tick::ZERO);
    assert_eq!(
        corrected.steps[0].inputs.membership_changes,
        [MembershipChange::Left(b), MembershipChange::Left(c)]
    );
    assert_eq!(corrected.steps[0].inputs.clients[0].client, a);
    assert_eq!(corrected.steps[0].inputs.clients.len(), 1);
    assert!(corrected.steps[1].inputs.membership_changes.is_empty());
}

#[test]
fn checksums_from_a_lost_guest_do_not_poison_the_new_history() {
    // C published snapshot 28 before it disappeared. The two survivors
    // only confirmed through 27, so snapshot 28 now has a different roster.
    let mut scenario = super::scenario::Scenario::seeded(0, 3);
    scenario.departure = Some(super::scenario::Loss::DuringFaults(669));
    scenario.start_ms = 0;
    scenario.heal_ms = 1200;
    scenario.loss_percent = 0;
    scenario.jitter_ms = 0;
    scenario.interval = 1;
    scenario.changes = vec![9];
    for (player, prediction) in scenario.players.iter_mut().zip([0, 1, 4]) {
        player.delay = 0;
        player.prediction = prediction;
        player.replay = 0;
        player.verify = false;
        player.period_ms = 14;
        player.poll_ms = 1;
        player.worker_ms = 0;
    }
    let observed = super::simulate(&scenario);
    assert_eq!(observed.cutoff, Some(27));
    assert!(observed.departed_checksum_ahead);
}

#[test]
fn reliable_freeze_and_resume_with_delayed_workers() {
    let mut scenario = super::scenario::Scenario::seeded(3, 3);
    scenario.changes.fill(0);
    scenario.departure = Some(super::scenario::Loss::Drained);
    scenario.players[1].prediction = 16;
    scenario.players[2].delay = 0;
    let observed = super::simulate(&scenario);
    assert_eq!(observed.departures, 2);
    assert!(observed.departure_corrections > 0);

    // With delay, C assigned through 72, but the survivors only confirmed
    // through 40 and 46. Never extend the departure to the assignment tip.
    scenario.changes.fill(32);
    let delayed = super::simulate(&scenario);
    assert!(delayed.unequal_freeze);
    assert_eq!(delayed.cutoff, Some(46));
}

// B is the only recipient of D's shots. Lose B during the transfer to A or
// just after A commits. C must obey the first decision before the second,
// even when the second departure takes effect at an earlier tick.
#[hegel::test]
fn losing_the_only_donor_cannot_reopen_a_commit(tc: TestCase) {
    let count = tc.draw(gs::integers::<u32>().min_value(1).max_value(8));
    let transferred = tc.draw(gs::integers::<u32>().max_value(count));
    let forwarded = tc.draw(gs::integers::<u32>().max_value(count + 1));
    donor_loss(count, transferred, forwarded);
}

#[test]
fn a_survivor_can_advance_between_two_departures() {
    donor_loss(5, 5, 6);
}

fn donor_loss(count: u32, transferred: u32, forwarded: u32) {
    let [a, b, c] = IDS;
    let d = ClientId(5);
    let mut group = sessions([a, b, c, d], Options::default());
    for n in 0..count {
        for i in 0..4 {
            group[i]
                .advance_tick(|| Controls {
                    shot: Some(n),
                    ..Controls::default()
                })
                .unwrap()
                .unwrap();
            while let Some(packet) = group[i].pop_datagram() {
                if i != 3 || packet.destination == b {
                    let index = [a, b, c, d]
                        .iter()
                        .position(|&id| id == packet.destination)
                        .unwrap();
                    group[index].receive_datagram(Duration::ZERO, [a, b, c, d][i], &packet.bytes);
                }
            }
        }
    }
    let [mut host, mut donor, mut survivor, _] = group;
    donor.advance_tick(Controls::default).unwrap();
    assert_eq!(donor.confirmed_until(), Tick(count));
    assert_eq!(host.confirmed_until(), Tick::ZERO);
    assert_eq!(survivor.confirmed_until(), Tick::ZERO);

    host.connection_lost(d);
    deliver(&mut host, a, &mut donor, b);
    deliver(&mut host, a, &mut survivor, c);
    for client in [&mut host, &mut donor, &mut survivor] {
        freeze(client);
    }
    deliver(&mut donor, b, &mut host, a);
    deliver(&mut survivor, c, &mut host, a);
    deliver(&mut host, a, &mut donor, b);
    for _ in 0..transferred {
        host.receive_reliable(b, &donor.pop_reliable(a).unwrap());
    }
    let committed = transferred == count;
    assert_eq!(host.recovering(), !committed);
    if committed {
        for _ in 0..forwarded {
            survivor.receive_reliable(a, &host.pop_reliable(c).unwrap());
        }
        assert_eq!(survivor.recovering(), forwarded <= count);
    }

    let shot = |n| Controls {
        shot: Some(n),
        ..Controls::default()
    };
    let advanced = committed && forwarded > count;
    if advanced {
        let batch = survivor.advance_tick(Controls::default).unwrap().unwrap();
        assert_eq!(batch.start, Tick::ZERO);
        for step in batch.steps {
            let n = step.snapshot_tick.0 - 1;
            let inputs = if n < count {
                expected(
                    &[(b, shot(n)), (d, shot(n)), (a, shot(n)), (c, shot(n))],
                    &[],
                )
            } else {
                expected(
                    &[(b, numbered(0)), (a, numbered(0)), (c, numbered(0))],
                    &[d],
                )
            };
            assert_eq!(step.inputs, inputs);
        }
        assert_eq!(survivor.confirmed_until(), Tick(count));
        assert_eq!(survivor.next_tick(), Tick(count + 1));
    }

    host.connection_lost(b);
    deliver(&mut donor, b, &mut host, a);
    deliver(&mut host, a, &mut survivor, c);
    freeze(&mut host);
    freeze(&mut survivor);
    deliver(&mut survivor, c, &mut host, a);
    deliver(&mut host, a, &mut survivor, c);

    let b_end = if advanced { count } else { 0 };
    let d_end = if committed { count } else { 0 };
    let history = |n| {
        let mut roster = Vec::new();
        if n < b_end {
            roster.push((b, shot(n)));
        }
        if n < d_end {
            roster.push((d, shot(n)));
        }
        let active = if n < count { shot(n) } else { numbered(0) };
        roster.extend([(a, active.clone()), (c, active)]);
        let mut left = Vec::new();
        if n == b_end {
            left.push(b);
        }
        if n == d_end {
            left.push(d);
        }
        expected(&roster, &left)
    };
    for (session, start) in [(&mut host, 0), (&mut survivor, b_end)] {
        assert!(!session.recovering());
        let batch = session.advance_tick(Controls::default).unwrap().unwrap();
        assert_eq!(batch.start, Tick(start));
        for step in batch.steps {
            assert_eq!(step.inputs, history(step.snapshot_tick.0 - 1));
        }
    }
    resume([&mut host, &mut survivor], c, history);
}

#[test]
fn the_closed_route_stays_quiet_while_the_other_guest_is_busy() {
    let [a, b, c] = IDS;
    let [mut authority, mut survivor, _] = sessions(IDS, Options::default());
    authority.advance_tick(Controls::default).unwrap();
    authority.handle_timeout(Duration::ZERO);
    authority.connection_lost(c);
    deliver(&mut authority, a, &mut survivor, b);
    freeze(&mut authority);

    // Probe and resend deadlines still apply to B. C's route is already
    // gone, even though its actual departure tick is not yet known.
    for n in 0..=4 {
        authority.handle_timeout(Duration::from_millis(250 * n));
        let mut sent = 0;
        while let Some(packet) = authority.pop_datagram() {
            assert_eq!(packet.destination, b);
            sent += 1;
        }
        assert!(sent > 0);
        assert!(authority.pop_reliable(c).is_none());
        assert!(authority.recovering());
    }
    freeze(&mut survivor);
    deliver(&mut survivor, b, &mut authority, a);
    deliver(&mut authority, a, &mut survivor, b);
    assert!(!authority.recovering() && !survivor.recovering());
}

#[test]
fn neither_worker_can_be_skipped_at_the_barrier() {
    let [a, b, c] = IDS;
    for busy in [a, b] {
        let [mut host, mut guest, _] = sessions(
            IDS,
            Options {
                checksum_interval: std::num::NonZeroU32::new(1),
                ..Options::default()
            },
        );
        for session in [&mut host, &mut guest] {
            let work = session.advance_tick(Controls::default).unwrap().unwrap();
            assert!(work.steps[0].needs_checksum);
        }
        host.connection_lost(c);
        deliver(&mut host, a, &mut guest, b);

        for (id, session) in [(a, &mut host), (b, &mut guest)] {
            if id == busy {
                assert_eq!(
                    session.advance_tick(|| unreachable!()).unwrap_err(),
                    AdvanceError::MissingChecksum(Tick(1))
                );
            } else {
                session.submit_checksum(Tick(1), 0);
                freeze(session);
            }
        }
        deliver(&mut guest, b, &mut host, a);
        assert!(host.recovering());
        assert!(host.pop_reliable(b).is_none());

        let last = if busy == a { &mut host } else { &mut guest };
        last.submit_checksum(Tick(1), 0);
        freeze(last);
        deliver(&mut guest, b, &mut host, a);
        deliver(&mut host, a, &mut guest, b);
        resume([&mut host, &mut guest], b, |n| {
            expected(
                &[(b, numbered(0)), (a, numbered(0))],
                (n == 0).then_some(c).as_slice(),
            )
        });
    }
}

#[test]
fn lockstep_keeps_the_sample_collected_before_recovery() {
    let [a, b, c] = IDS;
    let [mut host, mut guest, _] = sessions(
        IDS,
        Options {
            max_prediction: 0,
            ..Options::default()
        },
    );
    for session in [&mut host, &mut guest] {
        assert!(session.advance_tick(|| numbered(9)).unwrap().is_none());
    }
    send_to(&mut host, a, &mut guest, b);
    send_to(&mut guest, b, &mut host, a);
    host.connection_lost(c);
    deliver(&mut host, a, &mut guest, b);
    freeze(&mut host);
    freeze(&mut guest);
    deliver(&mut guest, b, &mut host, a);
    deliver(&mut host, a, &mut guest, b);
    for session in [&mut host, &mut guest] {
        let batch = session
            .advance_tick(|| panic!("resampled a stalled tick"))
            .unwrap()
            .unwrap();
        assert_eq!(
            batch.steps[0].inputs,
            expected(&[(b, numbered(9)), (a, numbered(9))], &[c])
        );
    }
    resume([&mut host, &mut guest], b, |_| {
        expected(&[(b, numbered(0)), (a, numbered(0))], &[])
    });
}

#[test]
fn overlapping_losses_transfer_both_streams() {
    let [a, b, c] = IDS;
    let d = ClientId(5);
    for lagging in [a, b] {
        for stale in [false, true] {
            let [mut host, mut guest, mut third, mut fourth] =
                sessions([a, b, c, d], Options::default());
            let (slow, fast, donor) = if lagging == a {
                (&mut host, &mut guest, b)
            } else {
                (&mut guest, &mut host, a)
            };
            for (source, id, value) in [(&mut third, c, 3), (&mut fourth, d, 4)] {
                source.advance_tick(|| numbered(value)).unwrap();
                send_to(source, id, fast, donor);
            }
            slow.advance_tick(Controls::default).unwrap();
            send_to(slow, lagging, fast, donor);
            let work = fast.advance_tick(Controls::default).unwrap().unwrap();
            let actual = expected(
                &[
                    (b, numbered(0)),
                    (d, numbered(4)),
                    (a, numbered(0)),
                    (c, numbered(3)),
                ],
                &[],
            );
            assert_eq!(work.steps[0].inputs, actual);
            send_to(fast, donor, slow, lagging);
            assert_eq!(fast.confirmed_until(), Tick(1));
            assert_eq!(slow.confirmed_until(), Tick::ZERO);

            // Either both prepares are queued, or the transport holds a
            // complete reply to the first one when the second loss occurs.
            host.connection_lost(c);
            let mut in_flight = Vec::new();
            if stale {
                deliver(&mut host, a, &mut guest, b);
                freeze(&mut guest);
                while let Some(message) = guest.pop_reliable(a) {
                    in_flight.push(message);
                }
                assert_eq!(in_flight.len(), 2);
            }
            host.connection_lost(d);
            deliver(&mut host, a, &mut guest, b);
            freeze(&mut guest);
            freeze(&mut host);
            for message in in_flight {
                host.receive_reliable(b, &message);
            }
            assert!(host.pop_event().unwrap().is_none());

            // Alternate directions one frame at a time, including between
            // the two fetches and their replies.
            for _ in 0..12 {
                if let Some(bytes) = guest.pop_reliable(a) {
                    host.receive_reliable(b, &bytes);
                }
                if let Some(bytes) = host.pop_reliable(b) {
                    guest.receive_reliable(a, &bytes);
                }
            }
            let slow = if lagging == a { &mut host } else { &mut guest };
            let corrected = slow.advance_tick(Controls::default).unwrap().unwrap();
            assert_eq!(corrected.start, Tick::ZERO);
            assert_eq!(corrected.steps[0].inputs, actual);
            let pair = [(b, numbered(0)), (a, numbered(0))];
            assert_eq!(corrected.steps[1].inputs, expected(&pair, &[d, c]));
            resume([&mut host, &mut guest], b, |n| {
                let left = [d, c];
                expected(&pair, if n == 1 { &left } else { &[] })
            });
        }
    }
}

#[test]
fn the_authority_hears_about_a_broken_route_until_the_last_input_arrives() {
    let [a, b, c] = IDS;
    let [mut host, mut guest, mut leaving] = sessions(IDS, Options::default());
    host.kick(c).unwrap();
    host.advance_tick(Controls::default).unwrap();
    guest.handle_timeout(Duration::ZERO);
    let now = Duration::from_secs(6);
    while let Some(packet) = host.pop_datagram() {
        let recipient = if packet.destination == b {
            &mut guest
        } else {
            &mut leaving
        };
        recipient.receive_datagram(now, a, &packet.bytes);
    }
    // C is scheduled for tick 2. A receives both inputs but B has neither.
    let mut missing = Vec::new();
    for n in 0..2 {
        leaving.advance_tick(|| numbered(n + 1)).unwrap();
        while let Some(packet) = leaving.pop_datagram() {
            if packet.destination == b {
                missing.push(packet.bytes);
            } else {
                host.receive_datagram(now, c, &packet.bytes);
            }
        }
    }
    deliver(&mut leaving, c, &mut host, a);
    guest.handle_timeout(now);
    deliver(&mut guest, b, &mut host, a);
    assert!(
        matches!(host.pop_event().unwrap(), Some(Event::LinkChanged { reporter, peer, degraded: true }) if reporter == b && peer == c)
    );

    // The first packet restores the route, not the missing final input.
    guest.receive_datagram(now, c, &missing[0]);
    deliver(&mut guest, b, &mut host, a);
    assert!(
        matches!(host.pop_event().unwrap(), Some(Event::LinkChanged { reporter, peer, degraded: false }) if reporter == b && peer == c)
    );
    assert!(host.pop_event().unwrap().is_none());
    guest.receive_datagram(now, c, &missing[1]);
    deliver(&mut guest, b, &mut host, a);
    assert!(
        matches!(host.pop_event().unwrap(), Some(Event::Released { client, .. }) if client == c)
    );
}
