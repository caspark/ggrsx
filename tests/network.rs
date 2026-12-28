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

fn pair(options: Options) -> [Session<Pad>; 2] {
    std::array::from_fn(|i| Session::new(IDS[i], IDS[0], [IDS[1 - i]], options).unwrap())
}

#[test]
fn only_accepted_datagrams_count_as_contact() {
    let [mut a, mut b] = pair(Options::default());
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
    let [mut host, mut guest] = pair(Options::default());
    guest.leave();
    host.receive_reliable(IDS[1], &guest.pop_reliable(IDS[0]).unwrap());

    assert!(host.pop_event().unwrap().is_none());
    assert_eq!(host.network_stats(IDS[1]).unwrap().last_received, None);
}

#[test]
fn repeated_inputs_and_receipts_count_as_contact_without_advancing() {
    let [mut a, mut b] = pair(Options::default());
    a.advance_tick(|| Pad(7)).unwrap().unwrap();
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
    b.set_target_input_delay(2).unwrap();
    b.advance_tick(Pad::default).unwrap().unwrap();
    assert_eq!(b.inputs_known_until(), Tick(1));
}

#[test]
fn probes_and_retries_continue_during_a_lockstep_wait() {
    let [mut a, mut b] = pair(Options {
        max_prediction: 0,
        ..Default::default()
    });
    assert!(a.advance_tick(Pad::default).unwrap().is_none());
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
    assert!(a.network_stats(IDS[1]).unwrap().waiting_for_input);
}

fn deliver(from: &mut Session<Pad>, id: ClientId, to: &mut Session<Pad>) {
    while let Some(packet) = from.pop_datagram() {
        to.receive_datagram(Duration::ZERO, id, &packet.bytes);
    }
}

#[test]
fn exact_prediction_limit_before_and_after_confirmation() {
    for max_prediction in [0, 1, 8] {
        let [mut a, mut b] = pair(Options {
            max_prediction,
            ..Default::default()
        });
        for tip in 0..max_prediction {
            assert!(!a.network_stats(IDS[1]).unwrap().waiting_for_input);
            let batch = a.advance_tick(Pad::default).unwrap().unwrap();

            assert_eq!(batch.start, Tick(tip));
            assert_eq!(batch.steps[0].inputs.clients[0].input, Pad::default());
            assert_eq!(a.confirmed_until(), Tick::ZERO);
        }

        assert!(a.network_stats(IDS[1]).unwrap().waiting_for_input);
        assert!(a.advance_tick(Pad::default).unwrap().is_none());
        assert!(a.advance_tick(|| unreachable!()).unwrap().is_none());

        b.advance_tick(|| Pad(8)).unwrap();
        deliver(&mut b, IDS[1], &mut a);
        assert!(!a.network_stats(IDS[1]).unwrap().waiting_for_input);
        let batch = a.advance_tick(|| unreachable!()).unwrap().unwrap();

        assert_eq!(batch.start, Tick(0));
        assert_eq!(batch.steps[0].inputs.clients[0].input, Pad(8));
        assert_eq!(a.confirmed_until(), Tick(1));
        assert_eq!(a.next_tick(), Tick(max_prediction + 1));
        assert!(a.advance_tick(Pad::default).unwrap().is_none());
    }
}

#[test]
fn one_receipt_makes_room_for_padding_but_does_not_supply_an_input() {
    let [mut a, mut b] = pair(Options {
        max_prediction: 1,
        ..Default::default()
    });
    a.advance_tick(Pad::default).unwrap().unwrap();
    let first = a.pop_datagram().unwrap();
    b.advance_tick(|| Pad(7)).unwrap().unwrap();
    let remote = b.pop_datagram().unwrap();

    // Tick 128 would be the 129th outstanding input, even though only
    // tick zero has been assigned so far.
    a.set_target_input_delay(127).unwrap();
    let stats = a.network_stats(IDS[1]).unwrap();
    assert_eq!(stats.unacked_inputs, 1);
    assert!(stats.waiting_for_input && stats.waiting_for_ack);
    assert!(a.advance_tick(|| unreachable!()).unwrap().is_none());

    assert!(b.receive_datagram(Duration::ZERO, IDS[0], &first.bytes));
    deliver(&mut b, IDS[1], &mut a);
    let stats = a.network_stats(IDS[1]).unwrap();
    assert!(stats.waiting_for_input && !stats.waiting_for_ack);

    assert!(a.advance_tick(|| Pad(4)).unwrap().is_none());
    assert_eq!(a.local_input(Tick(128)), Some(&Pad(4)));
    assert_eq!(a.network_stats(IDS[1]).unwrap().unacked_inputs, 128);
    assert!(!a.network_stats(IDS[1]).unwrap().waiting_for_ack);

    assert!(a.receive_datagram(Duration::ZERO, IDS[1], &remote.bytes));
    let batch = a.advance_tick(|| unreachable!()).unwrap().unwrap();
    assert_eq!(batch.start, Tick::ZERO);
    assert_eq!(a.next_tick(), Tick(2));

    a.set_target_input_delay(0).unwrap();
    assert!(a.network_stats(IDS[1]).unwrap().waiting_for_ack);
}

#[test]
fn raising_delay_after_sampling_only_blocks_the_next_fresh_sample() {
    let [mut a, mut b] = pair(Options {
        max_prediction: 1,
        ..Default::default()
    });
    a.advance_tick(Pad::default).unwrap().unwrap();
    assert!(a.advance_tick(|| Pad(9)).unwrap().is_none());
    a.set_target_input_delay(127).unwrap();
    let stats = a.network_stats(IDS[1]).unwrap();
    assert!(stats.waiting_for_input && !stats.waiting_for_ack);

    // B has never seen A's inputs. Supply enough for A to reach tick 2
    // with prediction still available, so only the receipt can block it.
    b.set_target_input_delay(1).unwrap();
    b.advance_tick(Pad::default).unwrap().unwrap();
    deliver(&mut b, IDS[1], &mut a);
    let stats = a.network_stats(IDS[1]).unwrap();
    assert_eq!(stats.unacked_inputs, 2);
    assert!(!stats.waiting_for_input && !stats.waiting_for_ack);

    a.advance_tick(|| unreachable!()).unwrap().unwrap();
    assert_eq!(a.next_tick(), Tick(2));
    assert_eq!(a.local_input(Tick(1)), Some(&Pad(9)));

    let stats = a.network_stats(IDS[1]).unwrap();
    assert!(!stats.waiting_for_input && stats.waiting_for_ack);
    assert!(a.advance_tick(|| unreachable!()).unwrap().is_none());
}

#[test]
fn a_departing_guest_needs_no_space_after_assigning_its_final_input() {
    let [mut host, mut guest] = pair(Options::default());
    guest.set_target_input_delay(127).unwrap();
    guest.advance_tick(Pad::default).unwrap().unwrap();
    assert!(guest.network_stats(IDS[0]).unwrap().waiting_for_ack);

    host.kick(IDS[1]).unwrap();
    host.advance_tick(Pad::default).unwrap().unwrap();
    deliver(&mut host, IDS[0], &mut guest);
    let stats = guest.network_stats(IDS[0]).unwrap();
    assert_eq!(stats.unacked_inputs, 128);
    assert!(!stats.waiting_for_ack);
    guest.advance_tick(|| unreachable!()).unwrap().unwrap();
    assert_eq!(guest.next_tick(), Tick(2));
}

#[test]
fn a_kick_cannot_be_repeated_after_link_loss_or_session_failure() {
    let [mut host, _] = pair(Options::default());
    host.kick(IDS[1]).unwrap();
    host.connection_lost(IDS[1]);
    assert!(host.recovering());
    assert_eq!(host.kick(IDS[1]), Err(KickError::NotActiveGuest(IDS[1])));

    let [mut host, _] = pair(Options::default());
    host.kick(IDS[1]).unwrap();
    host.receive_reliable(IDS[1], &[]);
    assert_eq!(
        host.kick(IDS[1]),
        Err(KickError::SessionFailed(SessionFailure::InvalidControl(
            IDS[1]
        )))
    );
}

#[test]
fn recovery_and_failure_suppress_both_waits() {
    let [mut host, mut guest] = pair(Options {
        max_prediction: 1,
        ..Default::default()
    });
    host.handle_timeout(Duration::ZERO);
    let in_flight = host.pop_datagram().unwrap();

    for (session, id) in [(&mut host, IDS[1]), (&mut guest, IDS[0])] {
        session.set_target_input_delay(127).unwrap();
        session.advance_tick(Pad::default).unwrap().unwrap();
        let stats = session.network_stats(id).unwrap();
        assert!(stats.waiting_for_input && stats.waiting_for_ack);

        session.connection_lost(id);
        let stats = session.network_stats(id).unwrap();
        assert!(!stats.waiting_for_input && !stats.waiting_for_ack);
        assert_eq!(session.next_timeout(), None);
    }

    assert!(host.recovering());
    assert!(!guest.receive_datagram(Duration::from_millis(1), IDS[0], &in_flight.bytes));
    assert_eq!(guest.network_stats(IDS[0]).unwrap().last_received, None);
    assert_eq!(
        guest.pop_event().unwrap_err(),
        SessionFailure::AuthorityLost
    );
}

#[test]
#[should_panic(expected = "checksum for snapshot 1")]
fn a_checksum_cannot_be_submitted_twice_for_one_batch() {
    let mut s = Session::new(
        IDS[0],
        IDS[0],
        [],
        Options {
            checksum_interval: std::num::NonZeroU32::new(1),
            ..Default::default()
        },
    )
    .unwrap();
    s.advance_tick(Pad::default).unwrap();
    s.submit_checksum(Tick(1), 7);
    s.submit_checksum(Tick(1), 7);
}

#[test]
fn distance_one_compares_replayed_result_and_requires_submission() {
    let mut s = Session::new(
        IDS[0],
        IDS[0],
        [],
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
    s.advance_tick(Pad::default).unwrap();

    assert!(matches!(
        s.advance_tick(|| unreachable!()),
        Err(AdvanceError::MissingChecksum(Tick(1)))
    ));
    assert!(s.pop_event().unwrap().is_none());
    s.submit_checksum(Tick(1), 7);

    let batch = s.advance_tick(Pad::default).unwrap().unwrap();

    assert_eq!(batch.start, Tick(0));
    s.submit_checksum(Tick(1), 8);
    assert!(matches!(s.pop_event().unwrap(), Some(Event::Desync {
        tick: Tick(1), first: (id, 7), second: (other, 8)
    }) if id == IDS[0] && other == id));
    s.submit_checksum(Tick(2), 9);
    assert!(s.advance_tick(Pad::default).unwrap().is_some());
    assert_eq!(s.confirmed_until(), Tick(2));
}

#[test]
fn lockstep_peers_detect_different_results() {
    let [mut a, mut b] = pair(Options {
        max_prediction: 0,
        checksum_interval: Some(NonZeroU32::MIN),
        ..Default::default()
    });

    assert!(a.advance_tick(Pad::default).unwrap().is_none());
    deliver(&mut a, IDS[0], &mut b);
    b.advance_tick(Pad::default).unwrap().unwrap();
    deliver(&mut b, IDS[1], &mut a);
    a.advance_tick(|| unreachable!()).unwrap().unwrap();
    a.submit_checksum(Tick(1), 42);
    b.submit_checksum(Tick(1), 99);
    a.advance_tick(Pad::default).unwrap();
    deliver(&mut a, IDS[0], &mut b);

    assert!(b.pop_event().unwrap().is_none());
    b.advance_tick(Pad::default).unwrap();

    let bytes = b.pop_reliable(IDS[0]).unwrap();
    a.receive_reliable(IDS[1], &bytes);
    assert!(
        matches!(a.pop_event().unwrap(), Some(Event::Desync {tick: Tick(1),first:(x,42),second:(y,99)}) if [x,y]==IDS)
    );
}

#[test]
fn replay_uses_departure_tick_instead_of_current_membership() {
    let [mut a, mut b] = pair(Options {
        sync_test: SyncTest::Replay {
            distance: NonZeroU16::new(3).unwrap(),
            verify: false,
        },
        ..Default::default()
    });
    b.advance_tick(Pad::default).unwrap();
    deliver(&mut b, IDS[1], &mut a);
    for _ in 0..3 {
        a.advance_tick(Pad::default).unwrap();
    }
    a.connection_lost(IDS[1]);
    assert!(a.advance_tick(|| unreachable!()).unwrap().is_none());
    let batch = a.advance_tick(Pad::default).unwrap().unwrap();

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
    let [mut a, mut b] = pair(Options::default());
    b.set_target_input_delay(30).unwrap();

    for step in 0..120 {
        let now = Duration::from_millis(step * 16);
        for s in [&mut a, &mut b] {
            s.advance_tick(Pad::default).unwrap().unwrap();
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
