use ggrsx::*;
use serde::{Deserialize, Serialize};
use std::{
    num::{NonZeroU16, NonZeroU32},
    time::Duration,
};

#[derive(Clone, Debug, PartialEq, Default, Serialize, Deserialize)]
struct Pad(u32);

impl Input for Pad {
    fn predict(&self) -> Self {
        Self(0)
    }

    fn pad(&self) -> Self {
        Self(0)
    }

    fn can_skip(&self, _: &Self) -> bool {
        false
    }
}

const IDS: [ClientId; 2] = [ClientId(71), ClientId(2)];

fn pair(options: Options) -> [(Rollback<Pad>, Network<Pad>); 2] {
    std::array::from_fn(|i| Rollback::online(IDS[i], IDS[0], [IDS[1 - i]], options).unwrap())
}

fn attempt(
    r: &mut Rollback<Pad>,
    n: &mut Network<Pad>,
    collect: impl FnOnce() -> Pad,
) -> Option<SimulationBatch<Pad>> {
    let attempt = r.advance_tick(n.drain_updates(), collect).unwrap();
    if let Some(update) = attempt.assignments {
        n.apply(update);
    }
    if attempt
        .batch
        .as_ref()
        .is_none_or(|batch| batch.steps.iter().all(|step| !step.needs_checksum))
        && let Some(progress) = r.take_progress().unwrap()
    {
        n.apply(progress);
    }
    attempt.batch
}

#[test]
fn only_accepted_datagrams_count_as_contact() {
    let [(_, mut a), (_, mut b)] = pair(Options::default());
    let start = Duration::from_secs(300);

    a.handle_timeout(start);
    let ping = a.pop_datagram().unwrap();
    a.handle_timeout(start);
    assert!(a.pop_datagram().is_none());
    assert_eq!(a.network_stats(IDS[1]).unwrap().last_received, None);

    let unknown = ClientId(3);
    assert!(a.network_stats(unknown).is_none());
    assert!(!a.receive_datagram(start, unknown, &ping.bytes));

    let arrival = start + Duration::from_millis(4);
    assert!(b.receive_datagram(arrival, IDS[0], &ping.bytes));
    assert_eq!(
        b.network_stats(IDS[0]).unwrap().last_received,
        Some(arrival)
    );

    let pong = b.pop_datagram().unwrap();
    let late = start + Duration::from_secs(5) + Duration::from_nanos(1);
    assert!(!a.receive_datagram(late, IDS[1], &pong.bytes));
    assert_eq!(a.network_stats(IDS[1]).unwrap().round_trip, None);
    assert_eq!(a.network_stats(IDS[1]).unwrap().last_received, None);

    a.handle_timeout(late);
    let fresh = a.pop_datagram().unwrap();
    assert!(b.receive_datagram(late, IDS[0], &fresh.bytes));
    assert_eq!(b.network_stats(IDS[0]).unwrap().last_received, Some(late));
    let reply = b.pop_datagram().unwrap();

    let now = late + Duration::from_millis(12);
    assert!(a.receive_datagram(now, IDS[1], &reply.bytes));
    assert_eq!(a.network_stats(IDS[1]).unwrap().last_received, Some(now));
    assert!(!a.receive_datagram(now, IDS[1], &reply.bytes));
    assert!(!a.receive_datagram(now, IDS[1], &[]));

    b.handle_timeout(now);
    assert!(a.receive_datagram(now, IDS[1], &b.pop_datagram().unwrap().bytes));
    assert_eq!(a.network_stats(IDS[1]).unwrap().last_received, Some(now));

    let later = now + Duration::from_millis(3);
    assert!(!a.receive_datagram(later, IDS[1], &reply.bytes));
    assert_eq!(a.network_stats(IDS[1]).unwrap().last_received, Some(now));
    assert!(!a.receive_datagram(later, IDS[1], &pong.bytes));
    let stats = a.network_stats(IDS[1]).unwrap();
    assert_eq!(stats.last_received, Some(now));
    assert_eq!(stats.round_trip, Some(Duration::from_millis(12)));
    assert!(a.pop_event().unwrap().is_none());
}

#[test]
fn a_reliable_leave_is_not_gameplay_contact() {
    let [(_, mut host), (_, mut guest)] = pair(Options::default());
    guest.leave();
    host.receive_reliable(IDS[1], &guest.pop_reliable(IDS[0]).unwrap());

    assert!(
        matches!(host.pop_event().unwrap(), Some(Event::Disconnected { client, reason: Departure::Left }) if client == IDS[1])
    );
    assert!(host.network_stats(IDS[1]).is_none());
    assert!(
        matches!(host.drain_updates().collect::<Vec<_>>().iter().map(NetworkUpdate::view).collect::<Vec<_>>().as_slice(), [Update::Left { client, end: Tick(0) }] if *client == IDS[1])
    );
    guest.connection_lost(IDS[0]);
    assert!(guest.pop_event().unwrap().is_none());
}

#[test]
fn a_known_end_releases_lockstep_while_the_report_is_blocked() {
    let [a, b] = IDS;
    let d = ClientId(3);
    let options = Options {
        max_prediction: 0,
        ..Default::default()
    };
    for unsent in [false, true] {
        let (mut ra, mut host) = Rollback::online(a, a, [b, d], options).unwrap();
        let (mut rb, mut guest) = Rollback::online(b, a, [a, d], options).unwrap();
        let (mut rd, mut leaving) = Rollback::online(d, a, [a, b], options).unwrap();
        assert!(attempt(&mut ra, &mut host, Pad::default).is_none());
        assert!(attempt(&mut rb, &mut guest, Pad::default).is_none());
        while let Some(packet) = host.pop_datagram() {
            if packet.destination == b {
                assert!(guest.receive_datagram(Duration::ZERO, a, &packet.bytes));
            }
        }
        while let Some(packet) = guest.pop_datagram() {
            if packet.destination == a {
                assert!(host.receive_datagram(Duration::ZERO, b, &packet.bytes));
            }
        }

        // Both survivors have zero inputs from D. Only the second run has
        // an assignment that reached D's network before departure.
        let last = rd.advance_tick([], || Pad(7)).unwrap().assignments.unwrap();
        if unsent {
            leaving.apply(last);
            leaving.leave();
        } else {
            leaving.leave();
            leaving.apply(last);
        }
        assert!(leaving.pop_datagram().is_none());
        host.receive_reliable(d, &leaving.pop_reliable(a).unwrap());
        guest.receive_reliable(a, &host.pop_reliable(b).unwrap());

        for (r, n) in [(&mut ra, &mut host), (&mut rb, &mut guest)] {
            let batch = attempt(r, n, || unreachable!());
            assert_eq!(batch.is_some(), !unsent);
            assert_eq!(r.confirmed_until(), Tick(u32::from(!unsent)));
        }

        host.receive_reliable(b, &guest.pop_reliable(a).unwrap());
        guest.receive_reliable(a, &host.pop_reliable(b).unwrap());
        for (r, n) in [(&mut ra, &mut host), (&mut rb, &mut guest)] {
            n.pop_event().unwrap();
            if unsent {
                let batch = attempt(r, n, || unreachable!()).unwrap();
                assert_eq!(
                    batch.steps[0].inputs.membership_changes,
                    [MembershipChange::Left(d)]
                );
            }
            assert_eq!(r.confirmed_until(), Tick(1));
            assert!(n.drain_updates().next().is_none());
        }
    }
}

#[test]
fn repeated_inputs_and_receipts_count_as_contact_without_advancing() {
    let [(mut ra, mut a), (mut rb, mut b)] = pair(Options::default());
    attempt(&mut ra, &mut a, || Pad(7)).unwrap();
    let input = a.pop_datagram().unwrap();

    for millis in [3, 3, 5] {
        let now = Duration::from_millis(millis);
        assert!(b.receive_datagram(now, IDS[0], &input.bytes));
        assert_eq!(b.network_stats(IDS[0]).unwrap().last_received, Some(now));

        let receipt = b.pop_datagram().unwrap();
        assert!(a.receive_datagram(now, IDS[1], &receipt.bytes));
        assert_eq!(a.network_stats(IDS[1]).unwrap().last_received, Some(now));
        assert_eq!(a.network_stats(IDS[1]).unwrap().unacked_inputs, 0);
    }

    // Give B more than one local input so only A limits the known prefix.
    rb.set_target_input_delay(2).unwrap();
    attempt(&mut rb, &mut b, Pad::default).unwrap();
    assert_eq!(rb.inputs_known_until(), Tick(1));
}

#[test]
fn probes_and_retries_continue_during_a_lockstep_wait() {
    let [(mut ra, mut a), (_, mut b)] = pair(Options {
        max_prediction: 0,
        ..Default::default()
    });
    assert!(attempt(&mut ra, &mut a, Pad::default).is_none());
    a.handle_timeout(Duration::ZERO);
    let ping = a.pop_datagram().unwrap();
    let inputs = a.pop_datagram().unwrap();
    assert!(b.receive_datagram(Duration::ZERO, IDS[0], &ping.bytes));
    let pong = b.pop_datagram().unwrap();

    for millis in [100, 200] {
        let now = Duration::from_millis(millis);
        assert_eq!(a.next_timeout(), Some(now));
        a.handle_timeout(now - Duration::from_nanos(1));
        assert!(a.pop_datagram().is_none());

        a.handle_timeout(now);
        assert_eq!(a.pop_datagram().unwrap().bytes, inputs.bytes);
        assert!(a.pop_datagram().is_none());
    }

    let probe_due = Duration::from_millis(250);
    assert_eq!(a.next_timeout(), Some(probe_due));
    a.handle_timeout(probe_due);
    assert!(b.receive_datagram(probe_due, IDS[0], &a.pop_datagram().unwrap().bytes));
    let second_pong = b.pop_datagram().unwrap();

    assert!(a.receive_datagram(Duration::from_secs(5), IDS[1], &pong.bytes));
    assert_eq!(
        a.network_stats(IDS[1]).unwrap().round_trip,
        Some(Duration::from_secs(5))
    );
    assert!(a.receive_datagram(Duration::from_secs(5), IDS[1], &second_pong.bytes));
    assert!(ra.waiting_for_input(IDS[1]));
}

fn deliver(from: &mut Network<Pad>, id: ClientId, to: &mut Network<Pad>) {
    while let Some(packet) = from.pop_datagram() {
        to.receive_datagram(Duration::ZERO, id, &packet.bytes);
    }
}

#[test]
fn exact_prediction_limit_before_and_after_confirmation() {
    for max_prediction in [0, 1, 8] {
        let [(mut ra, mut a), (mut rb, mut b)] = pair(Options {
            max_prediction,
            ..Default::default()
        });
        for tip in 0..max_prediction {
            assert!(!ra.waiting_for_input(IDS[1]));
            let batch = attempt(&mut ra, &mut a, Pad::default).unwrap();

            assert_eq!(batch.start, Tick(tip));
            assert_eq!(batch.steps[0].inputs.clients[0].input, Pad::default());
            assert_eq!(ra.confirmed_until(), Tick::ZERO);
        }

        assert!(ra.waiting_for_input(IDS[1]));
        assert!(attempt(&mut ra, &mut a, Pad::default).is_none());
        assert!(attempt(&mut ra, &mut a, || unreachable!()).is_none());

        attempt(&mut rb, &mut b, || Pad(8));
        deliver(&mut b, IDS[1], &mut a);
        assert!(ra.waiting_for_input(IDS[1]));
        let batch = attempt(&mut ra, &mut a, || unreachable!()).unwrap();

        assert_eq!(batch.start, Tick(0));
        assert_eq!(batch.steps[0].inputs.clients[0].input, Pad(8));
        assert_eq!(ra.confirmed_until(), Tick(1));
        assert_eq!(ra.next_tick(), Tick(max_prediction + 1));
        assert!(attempt(&mut ra, &mut a, Pad::default).is_none());
    }
}

#[test]
fn padding_needs_no_receipt_and_a_receipt_cannot_unlock_prediction() {
    let [(mut ra, mut a), (mut rb, mut b)] = pair(Options {
        max_prediction: 1,
        ..Default::default()
    });
    attempt(&mut ra, &mut a, Pad::default).unwrap();
    let first = a.pop_datagram().unwrap();
    attempt(&mut rb, &mut b, || Pad(7)).unwrap();
    let remote = b.pop_datagram().unwrap();

    ra.set_target_input_delay(127).unwrap();
    assert!(attempt(&mut ra, &mut a, || Pad(4)).is_none());
    assert_eq!(ra.local_input(Tick(128)), Some(&Pad(4)));
    assert_eq!(a.network_stats(IDS[1]).unwrap().unacked_inputs, 129);
    assert!(ra.waiting_for_input(IDS[1]));

    assert!(b.receive_datagram(Duration::ZERO, IDS[0], &first.bytes));
    deliver(&mut b, IDS[1], &mut a);
    assert_eq!(a.network_stats(IDS[1]).unwrap().unacked_inputs, 128);
    assert!(attempt(&mut ra, &mut a, || unreachable!()).is_none());

    assert!(a.receive_datagram(Duration::ZERO, IDS[1], &remote.bytes));
    let batch = attempt(&mut ra, &mut a, || unreachable!()).unwrap();
    assert_eq!(batch.start, Tick::ZERO);
    assert_eq!(ra.next_tick(), Tick(2));
}

#[test]
fn raising_delay_after_sampling_affects_only_the_next_fresh_sample() {
    let [(mut ra, mut a), (mut rb, mut b)] = pair(Options {
        max_prediction: 1,
        ..Default::default()
    });
    attempt(&mut ra, &mut a, Pad::default).unwrap();
    assert!(attempt(&mut ra, &mut a, || Pad(9)).is_none());
    ra.set_target_input_delay(127).unwrap();
    rb.set_target_input_delay(1).unwrap();
    attempt(&mut rb, &mut b, Pad::default).unwrap();
    deliver(&mut b, IDS[1], &mut a);

    attempt(&mut ra, &mut a, || unreachable!()).unwrap();
    assert_eq!(ra.local_input(Tick(1)), Some(&Pad(9)));
    assert_eq!(a.network_stats(IDS[1]).unwrap().unacked_inputs, 2);
    attempt(&mut ra, &mut a, || Pad(10)).unwrap();
    assert_eq!(ra.local_input(Tick(129)), Some(&Pad(10)));
    assert_eq!(a.network_stats(IDS[1]).unwrap().unacked_inputs, 130);
}

#[test]
fn kick_seals_both_directions_before_any_new_tick() {
    let [(mut ra, mut host), (mut rb, mut guest)] = pair(Options::default());
    rb.set_target_input_delay(127).unwrap();
    attempt(&mut rb, &mut guest, Pad::default).unwrap();
    let late = guest.pop_datagram().unwrap();
    attempt(&mut ra, &mut host, Pad::default).unwrap();
    host.handle_timeout(Duration::ZERO);
    host.kick(IDS[1]).unwrap();

    assert!(host.pop_datagram().is_none());
    assert!(host.next_timeout().is_none());
    assert!(!host.receive_datagram(Duration::ZERO, IDS[1], &late.bytes));
    assert_eq!(host.kick(IDS[1]), Err(KickError::NotActiveGuest(IDS[1])));
    assert!(matches!(
        host.pop_event().unwrap(),
        Some(Event::Disconnected {
            reason: Departure::Kicked,
            ..
        })
    ));
    guest.receive_reliable(IDS[0], &host.pop_reliable(IDS[1]).unwrap());
    guest.connection_lost(IDS[0]);
    assert!(matches!(guest.pop_event().unwrap(), Some(Event::Kicked)));
    assert!(guest.next_timeout().is_none());
    assert!(guest.pop_datagram().is_none());

    host.connection_lost(IDS[1]);
    assert!(host.pop_event().unwrap().is_none());
    let batch = attempt(&mut ra, &mut host, Pad::default).unwrap();
    assert_eq!(
        batch.steps[0].inputs.membership_changes,
        [MembershipChange::Left(IDS[1])]
    );
}

#[test]
fn failure_preempts_kicks_timers_and_late_updates() {
    let [(_, mut host), (mut rb, mut guest)] = pair(Options::default());
    host.receive_reliable(IDS[1], &[]);
    assert_eq!(
        host.kick(IDS[1]),
        Err(KickError::SessionFailed(SessionFailure::InvalidControl(
            IDS[1]
        )))
    );

    let late = rb.advance_tick([], Pad::default).unwrap();
    guest.connection_lost(IDS[0]);
    guest.apply(late.assignments.unwrap());
    guest.apply(rb.take_progress().unwrap().unwrap());
    guest.leave();
    assert!(guest.pop_datagram().is_none());
    assert!(guest.pop_reliable(IDS[0]).is_none());
    assert!(guest.next_timeout().is_none());
    assert_eq!(
        guest.pop_event().unwrap_err(),
        SessionFailure::AuthorityLost
    );
}

#[test]
#[should_panic(expected = "checksum for snapshot 1")]
fn a_checksum_cannot_be_submitted_twice_for_one_batch() {
    let mut s = Rollback::offline(
        IDS[0],
        Options {
            checksum_interval: std::num::NonZeroU32::new(1),
            ..Default::default()
        },
    )
    .unwrap();
    let _ = s.advance_tick([], Pad::default).unwrap();
    s.submit_checksum(Tick(1), 7);
    s.submit_checksum(Tick(1), 7);
}

#[test]
fn distance_one_compares_replayed_result_and_requires_submission() {
    let mut s = Rollback::offline(
        IDS[0],
        Options {
            sync_test: SyncTest::Replay {
                distance: NonZeroU16::MIN,
                verify: true,
            },
            max_prediction: 0,
            ..Default::default()
        },
    )
    .unwrap();
    let _ = s.advance_tick([], Pad::default).unwrap();

    assert!(matches!(
        s.advance_tick([], || unreachable!()),
        Err(AdvanceError::MissingChecksum(Tick(1)))
    ));
    s.submit_checksum(Tick(1), 7);

    let batch = s.advance_tick([], Pad::default).unwrap().batch.unwrap();

    assert_eq!(batch.start, Tick(0));
    assert!(matches!(s.submit_checksum(Tick(1), 8), Some(Desync {
        tick: Tick(1), first: (id, 7), second: (other, 8)
    }) if id == IDS[0] && other == id));
    s.submit_checksum(Tick(2), 9);
    assert!(s.advance_tick([], Pad::default).unwrap().batch.is_some());
    assert_eq!(s.confirmed_until(), Tick(2));
}

#[test]
fn lockstep_peers_detect_different_results() {
    let [(mut ra, mut a), (mut rb, mut b)] = pair(Options {
        max_prediction: 0,
        checksum_interval: Some(NonZeroU32::MIN),
        ..Default::default()
    });
    assert!(attempt(&mut ra, &mut a, Pad::default).is_none());
    deliver(&mut a, IDS[0], &mut b);
    attempt(&mut rb, &mut b, Pad::default).unwrap();
    deliver(&mut b, IDS[1], &mut a);
    attempt(&mut ra, &mut a, || unreachable!()).unwrap();
    ra.submit_checksum(Tick(1), 42);
    rb.submit_checksum(Tick(1), 99);
    a.apply(ra.take_progress().unwrap().unwrap());
    b.apply(rb.take_progress().unwrap().unwrap());

    assert!(b.pop_event().unwrap().is_none());
    let bytes = b.pop_reliable(IDS[0]).unwrap();
    a.receive_reliable(IDS[1], &bytes);
    assert!(
        matches!(a.pop_event().unwrap(), Some(Event::Desync(Desync { tick: Tick(1), first: (x, 42), second: (y, 99) })) if [x, y] == IDS)
    );
}

#[test]
fn replay_uses_departure_tick_instead_of_current_membership() {
    let [(mut ra, mut a), (mut rb, mut b)] = pair(Options {
        sync_test: SyncTest::Replay {
            distance: NonZeroU16::new(3).unwrap(),
            verify: false,
        },
        ..Default::default()
    });
    attempt(&mut rb, &mut b, Pad::default);
    deliver(&mut b, IDS[1], &mut a);
    for _ in 0..3 {
        attempt(&mut ra, &mut a, Pad::default);
    }
    a.connection_lost(IDS[1]);
    let batch = attempt(&mut ra, &mut a, Pad::default).unwrap();

    assert_eq!(batch.start, Tick(0));
    assert_eq!(batch.steps[0].inputs.clients.len(), 2);
    assert_eq!(
        batch.steps[1].inputs.membership_changes,
        [MembershipChange::Left(IDS[1])]
    );
    assert_eq!(batch.steps[2].inputs.clients.len(), 1);
    assert!(batch.steps[2].inputs.membership_changes.is_empty());
}

#[test]
fn ticks_never_wrap() {
    assert_eq!(Tick(u32::MAX).checked_add(1), Err(TickExhausted));
    assert_eq!(Tick(0) - Tick(u32::MAX), -i64::from(u32::MAX));
}

#[test]
fn pacing_is_independent_of_submission_delay() {
    let [(mut ra, mut a), (mut rb, mut b)] = pair(Options::default());
    rb.set_target_input_delay(30).unwrap();

    for step in 0..120 {
        let now = Duration::from_millis(step * 16);
        for (r, s) in [(&mut ra, &mut a), (&mut rb, &mut b)] {
            attempt(r, s, Pad::default).unwrap();
            s.handle_timeout(now);
        }
        while let Some(d) = a.pop_datagram() {
            b.receive_datagram(now, IDS[0], &d.bytes);
        }
        while let Some(d) = b.pop_datagram() {
            a.receive_datagram(now, IDS[1], &d.bytes);
        }
        while let Some(d) = a.pop_datagram() {
            b.receive_datagram(now, IDS[0], &d.bytes);
        }

        assert_eq!(a.tick_advantage(), 0.);
        assert_eq!(b.tick_advantage(), 0.);
    }
}
