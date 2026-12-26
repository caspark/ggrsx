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
fn timer_deadlines_and_recovery() {
    let [mut a, mut b] = pair(Options::default());

    let start = Duration::from_secs(300);
    a.handle_timeout(start);

    assert!(a.next_timeout().unwrap() > start);
    let ping = a.pop_datagram().unwrap();
    a.handle_timeout(start);

    assert!(a.pop_datagram().is_none());
    b.receive_datagram(start, IDS[0], &ping.bytes);
    a.handle_timeout(start + Duration::from_secs(3));

    assert!(matches!(
        a.pop_event().unwrap(),
        Some(Event::Interrupted { .. })
    ));
    a.receive_datagram(
        start + Duration::from_secs(3),
        IDS[1],
        &b.pop_datagram().unwrap().bytes,
    );
    assert!(matches!(a.pop_event().unwrap(), Some(Event::Resumed(_))));
    assert_eq!(
        a.network_stats(IDS[1]).unwrap().round_trip,
        Some(Duration::from_secs(3))
    );
    a.handle_timeout(start + Duration::from_secs(8));

    assert!(matches!(
        a.pop_event().unwrap(),
        Some(Event::Interrupted { .. })
    ));
    assert!(matches!(
        a.pop_event().unwrap(),
        Some(Event::LinkChanged { peer, degraded: true, .. }) if peer == IDS[1]
    ));
    assert!(a.next_timeout().unwrap() > start + Duration::from_secs(8));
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
            let batch = a.advance_tick(Pad::default).unwrap().unwrap();

            assert_eq!(batch.start, Tick(tip));
            assert_eq!(batch.steps[0].inputs.clients[0].input, Pad::default());
            assert_eq!(a.confirmed_until(), Tick::ZERO);
        }

        assert!(a.advance_tick(Pad::default).unwrap().is_none());
        assert!(a.advance_tick(|| unreachable!()).unwrap().is_none());
        b.advance_tick(|| Pad(8)).unwrap();
        deliver(&mut b, IDS[1], &mut a);
        let batch = a.advance_tick(|| unreachable!()).unwrap().unwrap();

        assert_eq!(batch.start, Tick(0));
        assert_eq!(batch.steps[0].inputs.clients[0].input, Pad(8));
        assert_eq!(a.confirmed_until(), Tick(1));
        assert_eq!(a.next_tick(), Tick(max_prediction + 1));
        assert!(a.advance_tick(Pad::default).unwrap().is_none());
    }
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
