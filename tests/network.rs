use ggrsx::*;
use hegel::{TestCase, generators as gs};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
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
    std::array::from_fn(|i| Session::new(IDS[i], [IDS[1 - i]], options).unwrap())
}

/// The test decides when each packet arrives or whether to drop it. Once
/// delivery returns to normal, both games should match the same sequence of
/// saved states as if every input had arrived on time.
#[hegel::test]
fn delivery_recovers(tc: TestCase) {
    let trace = tc.draw(gs::vecs(gs::integers::<u8>()).max_size(100));
    let delays = [
        tc.draw(gs::integers::<u32>().max_value(30)),
        tc.draw(gs::integers::<u32>().max_value(30)),
    ];

    let distance = tc.draw(gs::integers::<u16>().max_value(5));
    let options = Options {
        max_prediction: tc.draw(gs::integers::<u32>().max_value(8)),
        sync_test: NonZeroU16::new(distance).map_or(SyncTest::Disabled, |distance| {
            SyncTest::Replay {
                distance,
                verify: true,
            }
        }),
        checksum_interval: NonZeroU32::new(4),
        ..Default::default()
    };

    let mut sessions = pair(options);

    let mut history = [vec![0u128], vec![0u128]];
    // Each client submits 1, 2, 3, ... after its initial delay. Giving one
    // client's input a larger weight makes a swapped roster easy to spot.
    let mut reference = vec![0u128];
    for tick in 0u32..500 {
        let expected = (tick + 1).saturating_sub(delays[1]) as u128 * 1000
            + (tick + 1).saturating_sub(delays[0]) as u128;
        reference.push(
            reference
                .last()
                .unwrap()
                .wrapping_mul(31)
                .wrapping_add(expected),
        );
    }

    let mut scheduled = BTreeMap::<u64, Vec<(usize, Vec<u8>)>>::new();
    let mut samples = [0u32; 2];

    let mut decisions = trace.iter().copied();
    for (s, d) in sessions.iter_mut().zip(delays) {
        s.set_target_input_delay(d).unwrap();
    }

    for step in 0..500 {
        let now = Duration::from_millis(step * 16);

        for (dest, bytes) in scheduled.remove(&step).unwrap_or_default() {
            sessions[dest].receive(now, IDS[1 - dest], &bytes);
        }

        for (i, s) in sessions.iter_mut().enumerate() {
            s.handle_timeout(now);

            assert!(s.pop_event().unwrap().is_none());
            let tick = s.next_tick().0;
            if let Some(values) = s
                .advance_tick(|| {
                    samples[i] += 1;
                    Pad(samples[i])
                })
                .unwrap()
            {
                assert!(values.start.0 >= tick.saturating_sub(s.rollback_window() as u32));
                let states = &mut history[i];
                states.truncate(values.start.0 as usize + 1);
                for step in values.steps {
                    assert_eq!(step.inputs.clients.len(), 2);
                    let [a, b] = &step.inputs.clients[..] else {
                        unreachable!()
                    };

                    assert_eq!((a.client, b.client), (IDS[1], IDS[0]));
                    let value = states
                        .last()
                        .unwrap()
                        .wrapping_mul(31)
                        .wrapping_add(a.input.0 as u128 * 1000 + b.input.0 as u128);
                    assert_eq!(step.snapshot_tick, Tick(states.len() as u32));
                    if step.needs_checksum {
                        s.submit_checksum(step.snapshot_tick, value).unwrap();
                    }
                    states.push(value);
                }
            }
            let confirmed = s.confirmed_until().0 as usize;
            let replay_start = s.next_tick().0.saturating_sub(u32::from(distance));
            assert_eq!(
                s.earliest_replay_tick(),
                Tick(replay_start.min(confirmed as u32))
            );

            assert_eq!(history[i][..=confirmed], reference[..=confirmed]);
            assert!(s.next_tick() - s.confirmed_until() <= options.max_prediction as i64);

            while let Some(packet) = s.pop_outgoing() {
                let choice = decisions.next().unwrap_or(1);
                if choice % 4 == 0 {
                    continue;
                }
                if choice % 7 == 0 {
                    scheduled
                        .entry(step + 1)
                        .or_default()
                        .push((1 - i, packet.bytes.clone()));
                }
                scheduled
                    .entry(step + 1 + (choice / 8) as u64)
                    .or_default()
                    .push((1 - i, packet.bytes));
            }
        }

        if sessions.iter().all(|s| s.confirmed_until().0 >= 80) {
            return;
        }
    }
    panic!("stalled after delivery recovered");
}

#[test]
fn timer_deadlines_and_recovery() {
    let [mut a, mut b] = pair(Options::default());

    let start = Duration::from_secs(300);
    a.handle_timeout(start);

    assert!(a.next_timeout().unwrap() > start);
    let ping = a.pop_outgoing().unwrap();
    a.handle_timeout(start);

    assert!(a.pop_outgoing().is_none());
    b.receive(start, IDS[0], &ping.bytes);
    a.handle_timeout(start + Duration::from_secs(3));

    assert!(matches!(
        a.pop_event().unwrap(),
        Some(Event::Interrupted { .. })
    ));
    a.receive(
        start + Duration::from_secs(3),
        IDS[1],
        &b.pop_outgoing().unwrap().bytes,
    );
    assert!(matches!(a.pop_event().unwrap(), Some(Event::Resumed(_))));
    assert_eq!(
        a.network_stats(IDS[1]).unwrap().round_trip,
        Some(Duration::from_secs(3))
    );
    a.handle_timeout(start + Duration::from_secs(8));

    assert!(matches!(
        a.pop_event().unwrap(),
        Some(Event::Disconnected(_))
    ));
    assert_eq!(a.next_timeout(), None);
}

fn deliver(from: &mut Session<Pad>, id: ClientId, to: &mut Session<Pad>) {
    while let Some(packet) = from.pop_outgoing() {
        to.receive(Duration::ZERO, id, &packet.bytes);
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
fn distance_one_compares_replayed_result_and_requires_submission() {
    let mut s = Session::new(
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
    s.submit_checksum(Tick(1), 7).unwrap();

    assert_eq!(
        s.submit_checksum(Tick(1), 7),
        Err(ChecksumError::UnexpectedChecksum(Tick(1)))
    );

    let batch = s.advance_tick(Pad::default).unwrap().unwrap();

    assert_eq!(batch.start, Tick(0));
    assert_eq!(
        s.submit_checksum(Tick(1), 8),
        Err(ChecksumError::SessionFailed(
            SessionFailure::ReplayMismatch(Tick(1))
        ))
    );
    assert_eq!(
        s.advance_tick(|| panic!("the game collected another sample after a replay mismatch"))
            .unwrap_err(),
        AdvanceError::SessionFailed(SessionFailure::ReplayMismatch(Tick(1)))
    );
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
    a.submit_checksum(Tick(1), 42).unwrap();
    b.submit_checksum(Tick(1), 99).unwrap();
    a.advance_tick(Pad::default).unwrap();
    deliver(&mut a, IDS[0], &mut b);

    assert!(b.pop_event().unwrap().is_none());
    b.advance_tick(Pad::default).unwrap();

    assert!(matches!(
        b.pop_event().unwrap(),
        Some(Event::Desync {
            tick: Tick(1),
            local: 99,
            remote: 42,
            ..
        })
    ));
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
    a.disconnect(IDS[1]).unwrap();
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
        while let Some(d) = a.pop_outgoing() {
            b.receive(now, IDS[0], &d.bytes);
        }
        while let Some(d) = b.pop_outgoing() {
            a.receive(now, IDS[1], &d.bytes);
        }
        while let Some(d) = a.pop_outgoing() {
            b.receive(now, IDS[0], &d.bytes);
        }

        assert_eq!(a.tick_advantage(), 0.);
        assert_eq!(b.tick_advantage(), 0.);
    }
}
