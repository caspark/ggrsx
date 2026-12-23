use super::{
    model::Controls,
    scenario::{IDS, Scenario},
    simulate,
};
use ggrsx::{
    AdvanceError, ChecksumError, ClientId, Event, MembershipChange, Options, Session,
    SessionFailure, Tick,
};
use std::time::Duration;

#[test]
fn repeating_a_lost_departure_corrects_the_roster() {
    let mut scenario = Scenario::seeded(3, 3);
    scenario.departure = true;
    scenario.players[1].prediction = 16;
    scenario.players[2].delay = 0;
    scenario.changes.fill(0);

    let observed = simulate(&scenario);
    assert!(observed.departures > 1);
    assert!(observed.departure_corrections > 0);
}

#[test]
fn a_late_departure_cannot_revoke_a_confirmed_tick() {
    for already_departed in [false, true] {
        contradict_confirmed_input(already_departed);
    }
}

fn contradict_confirmed_input(already_departed: bool) {
    let [mut a, mut b, mut c] = sessions(Options {
        checksum_interval: std::num::NonZeroU32::new(1),
        ..Options::default()
    });

    // Only A receives C's input. B reports an earlier cutoff after A has
    // confirmed C's shot. This is fatal even if A already saw C leave.
    let shot = Controls {
        shot: Some(17),
        ..Controls::default()
    };
    b.advance_tick(Controls::default).unwrap().unwrap();
    c.advance_tick(|| shot.clone()).unwrap().unwrap();
    exchange(&mut b, IDS[1], &mut a, IDS[0], Duration::ZERO);
    exchange(&mut c, IDS[2], &mut a, IDS[0], Duration::ZERO);

    if already_departed {
        a.disconnect(IDS[2]).unwrap();
        expect_disconnect(&mut a, IDS[2]);
    }

    let batch = a.advance_tick(Controls::default).unwrap().unwrap();
    assert_eq!(a.confirmed_until(), Tick(1));
    assert!(batch.steps[0].needs_checksum);
    assert_eq!(batch.steps[0].inputs.clients[2].input, shot);

    b.disconnect(IDS[2]).unwrap();
    exchange(&mut b, IDS[1], &mut a, IDS[0], Duration::from_millis(1));

    let failure = SessionFailure::HistoryUnavailable(Tick::ZERO);
    assert_eq!(a.pop_event().unwrap_err(), failure);
    assert_eq!(
        a.submit_checksum(Tick(1), 0),
        Err(ChecksumError::SessionFailed(failure))
    );
    assert_eq!(
        a.advance_tick(|| panic!("collected after a failure"))
            .unwrap_err(),
        AdvanceError::SessionFailed(failure)
    );
    assert_eq!(a.confirmed_until(), Tick(1));
    assert_eq!(a.pop_event().unwrap_err(), failure);
    assert!(a.pop_outgoing().is_none());
    assert_eq!(a.next_timeout(), None);
}

#[test]
fn simultaneous_timeouts_correct_both_predictions_in_id_order() {
    let [a, b, c] = IDS;
    let mut survivor = Session::new(a, [c, b], Options::default()).unwrap();

    let original = survivor.advance_tick(Controls::default).unwrap().unwrap();
    assert_eq!(original.steps[0].inputs.clients.len(), 3);
    assert_eq!(survivor.confirmed_until(), Tick::ZERO);

    // Both peers disappear before sending anything. Their notices arrive at
    // the same deadline, but their removals belong on the first replay step.
    let deadline = Options::default().disconnect_timeout;
    let mut now = Duration::ZERO;
    loop {
        check_silence(&mut survivor, now, &[b, c]);
        while survivor.pop_outgoing().is_some() {}
        if now == deadline {
            break;
        }

        let next = survivor.next_timeout().unwrap();
        assert!(next > now && next <= deadline);
        now = next;
    }
    assert_eq!(survivor.next_timeout(), None);

    let corrected = survivor.advance_tick(Controls::default).unwrap().unwrap();
    assert_eq!(corrected.start, Tick::ZERO);
    assert_eq!(survivor.confirmed_until(), Tick(2));
    assert_eq!(corrected.steps.len(), 2);
    for step in &corrected.steps {
        assert_eq!(step.inputs.clients.len(), 1);
        assert_eq!(step.inputs.clients[0].client, a);
    }
    assert_eq!(
        corrected.steps[0].inputs.membership_changes,
        [MembershipChange::Left(b), MembershipChange::Left(c)]
    );
    assert!(corrected.steps[1].inputs.membership_changes.is_empty());
}

#[test]
fn survivors_use_only_the_departing_inputs_they_received() {
    for delay in [0, 2, 127] {
        for missing_at_a in [false, true] {
            stop_third_client(delay, missing_at_a);
        }
    }
}

fn stop_third_client(delay: u32, missing_at_a: bool) {
    let [a, b, c] = IDS;
    let [mut first, mut second, mut leaving] = sessions(Options {
        max_prediction: 1,
        target_bytes: 64,
        ..Options::default()
    });

    let last = Controls {
        held: true,
        shot: Some(17),
        number: 0,
    };
    leaving.set_target_input_delay(delay).unwrap();
    leaving.advance_tick(|| last.clone()).unwrap().unwrap();
    while let Some(packet) = leaving.pop_outgoing() {
        if packet.destination == b {
            second.receive(Duration::ZERO, c, &packet.bytes);
        } else if !missing_at_a {
            first.receive(Duration::ZERO, c, &packet.bytes);
        }
    }

    let mut now = Duration::ZERO;
    let cutoff = if missing_at_a {
        // B reports a later departure than A can support. Let A send its
        // earlier cutoff back before either survivor confirms an input.
        second.disconnect(c).unwrap();
        expect_disconnect(&mut second, c);
        assert!(first.pop_event().unwrap().is_none());

        exchange(&mut second, b, &mut first, a, now);
        expect_disconnect(&mut first, c);
        exchange(&mut first, a, &mut second, b, now);
        0
    } else {
        // Pause the game but keep A and B talking. Neither their probes nor
        // their replies should change the deadline for C, last heard at zero.
        let deadline = Options::default().disconnect_timeout;
        loop {
            for survivor in [&mut first, &mut second] {
                check_silence(survivor, now, &[c]);
            }

            exchange(&mut first, a, &mut second, b, now);
            exchange(&mut second, b, &mut first, a, now);
            if now == deadline {
                break;
            }

            let next = first
                .next_timeout()
                .unwrap()
                .min(second.next_timeout().unwrap());
            assert!(next > now && next <= deadline);
            now = next;
        }
        delay + 1
    };

    // C’s last real command must play exactly once if both survivors had it,
    // even though it was assigned to a tick beyond the pause.
    for n in 0..cutoff + 3 {
        for survivor in [&mut first, &mut second] {
            assert!(survivor.pop_event().unwrap().is_none());
            let batch = survivor.advance_tick(Controls::default).unwrap().unwrap();
            assert_eq!(batch.start, Tick(n));
            assert_eq!(batch.steps.len(), 1);

            let inputs = &batch.steps[0].inputs;
            let change = (n == cutoff).then_some(MembershipChange::Left(c));
            assert_eq!(inputs.membership_changes, change.as_slice());

            let roster: Vec<_> = inputs.clients.iter().map(|entry| entry.client).collect();
            if n < cutoff {
                assert_eq!(roster, [b, a, c]);
                let entry = &inputs.clients[2];
                assert_eq!(
                    entry.input,
                    if n == delay {
                        last.clone()
                    } else {
                        Controls::default()
                    }
                );
            } else {
                assert_eq!(roster, [b, a]);
            }
            assert_eq!(survivor.confirmed_until(), Tick(n));
        }

        now += Duration::from_millis(16);
        exchange(&mut first, a, &mut second, b, now);
        exchange(&mut second, b, &mut first, a, now);
    }
}

// All silent peers were last heard at zero. Notice order is not part of
// the contract, but the identities, times and number of notices are.
fn check_silence(survivor: &mut Session<Controls>, now: Duration, silent: &[ClientId]) {
    let deadline = Options::default().disconnect_timeout;
    survivor.handle_timeout(now);

    let mut notices = Vec::new();
    while let Some(event) = survivor.pop_event().unwrap() {
        match event {
            Event::Interrupted {
                client,
                deadline: at,
            } if now == deadline / 2 && at == deadline => notices.push(client),
            Event::Disconnected(id) if now == deadline => notices.push(id),
            _ => panic!("unexpected event at {now:?}: {event:?}"),
        }
    }

    if now == deadline / 2 || now == deadline {
        notices.sort();
        assert_eq!(notices, silent, "notices at {now:?}");
    }
}

fn sessions(options: Options) -> [Session<Controls>; 3] {
    IDS.map(|id| Session::new(id, IDS.into_iter().filter(|&other| other != id), options).unwrap())
}

fn expect_disconnect(session: &mut Session<Controls>, expected: ClientId) {
    assert!(
        matches!(session.pop_event().unwrap(), Some(Event::Disconnected(id)) if id == expected)
    );
    assert!(session.pop_event().unwrap().is_none());
}

fn exchange(
    source: &mut Session<Controls>,
    from: ClientId,
    destination: &mut Session<Controls>,
    to: ClientId,
    now: Duration,
) {
    while let Some(packet) = source.pop_outgoing() {
        if packet.destination == to {
            destination.receive(now, from, &packet.bytes);
        }
    }
}
