use super::*;
use crate::{
    SyncTest,
    tests::{A, B, Byte},
};
use hegel::{TestCase, generators as gs};
use serde::{Deserialize, Serialize};
use std::num::{NonZeroU16, NonZeroU32};

fn new() -> Rollback<Byte> {
    Rollback::online(A, A, [B], Options::default()).unwrap().0
}

#[test]
fn verify_only_the_unchanged_prefix_even_if_inputs_arrive_during_execution() {
    let options = Options {
        sync_test: SyncTest::Replay {
            distance: NonZeroU16::new(3).unwrap(),
            verify: true,
        },
        checksum_interval: Some(NonZeroU32::MIN),
        ..Default::default()
    };

    let (mut s, _) = Rollback::online(A, A, [B], options).unwrap();
    let mut inbox = Vec::new();
    for _ in 0..3 {
        let batch = s.advance_tick([], Byte::default).unwrap().batch.unwrap();
        if s.next_tick() == Tick(3) {
            inbox.push(NetworkUpdate::Inputs {
                client: B,
                start: Tick(0),
                values: vec![Byte(0), Byte(5), Byte(5)],
            });

            assert_eq!(s.confirmed_until(), Tick(0));
        }

        for step in batch.steps {
            assert!(step.needs_checksum);
            s.submit_checksum(step.snapshot_tick, 0);
        }
    }
    let corrected = s
        .advance_tick(inbox.drain(..), Byte::default)
        .unwrap()
        .batch
        .unwrap();

    assert_eq!(corrected.start, Tick(0));
    assert_eq!(corrected.steps[1].inputs.clients[0].input, Byte(5));
    assert_eq!(s.requested[&Tick(1)], Some(0));
    assert_eq!(s.requested[&Tick(2)], None);
    s.submit_checksum(Tick(1), 0);
    for t in 2..=4 {
        s.submit_checksum(Tick(t), 5);
    }
    s.advance_tick([], Byte::default).unwrap().batch.unwrap();

    assert_eq!(s.requested[&Tick(2)], Some(5));
    assert!(matches!(
        s.submit_checksum(Tick(2), 0),
        Some(Desync {
            tick: Tick(2),
            first: (A, 5),
            second: (A, 0)
        })
    ));
}

#[hegel::test]
fn prediction_repeats_without_chaining(tc: TestCase) {
    let seed = tc.draw(gs::integers::<u8>());
    let gap = tc.draw(gs::integers::<u32>().max_value(127));

    let (mut s, _) = Rollback::online(
        A,
        A,
        [B],
        Options {
            max_prediction: gap,
            ..Default::default()
        },
    )
    .unwrap();
    s.advance_tick(
        [NetworkUpdate::Inputs {
            client: B,
            start: Tick(0),
            values: vec![Byte(seed)],
        }],
        Byte::default,
    )
    .unwrap()
    .batch
    .unwrap();

    for _ in 0..gap {
        let batch = s.advance_tick([], Byte::default).unwrap().batch.unwrap();
        let remote = &batch.steps[0].inputs.clients[0];

        assert_eq!(s.confirmed_until(), Tick(1));
        assert_eq!(remote.input, Byte(seed.wrapping_add(1)));
    }

    assert!(s.advance_tick([], Byte::default).unwrap().batch.is_none());
}

#[hegel::test]
fn correction_only_uses_earliest_mismatch(tc: TestCase) {
    let c = ClientId(6);
    let d = ClientId(7);
    let peers = [B, c, d];
    let (mut s, _) = Rollback::online(A, A, peers, Options::default()).unwrap();
    for _ in 0..8 {
        s.advance_tick([], Byte::default).unwrap().batch.unwrap();
    }

    assert!(s.advance_tick([], Byte::default).unwrap().batch.is_none());

    for id in peers {
        assert!(s.waiting_for_input(id));
    }

    let first = tc.draw(gs::integers::<u32>().max_value(7));
    let second = tc.draw(gs::integers::<u32>().max_value(7));
    let updates = [(B, first), (c, second)].map(|(client, index)| {
        let mut values = vec![Byte(0); index as usize];
        values.push(Byte(1));
        NetworkUpdate::Inputs {
            client,
            start: Tick::ZERO,
            values,
        }
    });
    let batch = s
        .advance_tick(updates, || unreachable!())
        .unwrap()
        .batch
        .unwrap();
    assert!(!s.waiting_for_input(B));
    assert!(!s.waiting_for_input(c));

    assert_eq!(batch.start, Tick(first.min(second)));
    assert_eq!(batch.steps.last().unwrap().snapshot_tick, Tick(8));
    assert!(batch.steps.iter().all(|step| !step.needs_checksum));
    assert_eq!(s.next_tick(), Tick(8));
    assert!(s.waiting_for_input(d));
    assert_eq!(s.confirmed_until(), Tick(0));
}

#[hegel::test]
fn checksum_schedule_includes_replayed_snapshots(tc: TestCase) {
    let verify = tc.draw(gs::booleans());
    let distance = tc.draw(gs::integers::<u16>().max_value(12));
    let period = tc.draw(gs::integers::<u32>().min_value(1).max_value(9));

    let mut s = Rollback::offline(
        A,
        Options {
            sync_test: NonZeroU16::new(distance).map_or(SyncTest::Disabled, |distance| {
                SyncTest::Replay { distance, verify }
            }),
            checksum_interval: NonZeroU32::new(period),
            ..Default::default()
        },
    )
    .unwrap();

    for n in 0u32..10 {
        let batch = s.advance_tick([], Byte::default).unwrap().batch.unwrap();

        assert_eq!(batch.start, Tick(n.saturating_sub(u32::from(distance))));
        assert_eq!(
            s.confirmed_until(),
            Tick((n + 1).saturating_sub(u32::from(distance)))
        );
        assert_eq!(batch.steps.len(), (n + 1 - batch.start.0) as usize);
        for (t, step) in (batch.start.0 + 1..=n + 1).zip(batch.steps) {
            assert_eq!(step.snapshot_tick, Tick(t));
            let required = verify && distance > 0 || t.is_multiple_of(period);

            assert_eq!(step.needs_checksum, required);
            if required {
                s.submit_checksum(Tick(t), u128::from(t));
            }

            assert!(!s.requested.contains_key(&Tick(t)));
        }
    }
}

#[hegel::test]
fn rejected_delay_preserves_the_previous_target(tc: TestCase) {
    let mut session = new();
    let previous = tc.draw(gs::integers::<u32>().max_value(127));
    session.set_target_input_delay(previous).unwrap();
    let invalid = tc.draw(gs::integers::<u32>().min_value(128));

    assert_eq!(
        session.set_target_input_delay(invalid),
        Err(InvalidInputDelay(invalid))
    );
    assert_eq!(session.target_input_delay(), previous);
    assert_eq!(session.effective_input_delay(), previous);
}

#[test]
fn a_failed_sample_cannot_be_collected_again() {
    let mut session = new();
    session.next = Tick(u32::MAX);
    session.streams.get_mut(&A).unwrap().until = session.next;
    assert_eq!(
        session.advance_tick([], Byte::default).unwrap_err(),
        AdvanceError::SessionFailed(SessionFailure::TickExhausted)
    );
    assert_eq!(
        session
            .advance_tick([], || panic!("a failed session asked for another sample"))
            .unwrap_err(),
        AdvanceError::SessionFailed(SessionFailure::TickExhausted)
    );
}

#[derive(Debug, Default, Clone, PartialEq, Deserialize)]
struct Unencodable;

impl Serialize for Unencodable {
    fn serialize<S: serde::Serializer>(&self, _: S) -> Result<S::Ok, S::Error> {
        Err(serde::ser::Error::custom("test serialization failure"))
    }
}

impl Input for Unencodable {
    fn predict(&self) -> Self {
        Self
    }

    fn pad(&self) -> Self {
        Self
    }

    fn can_skip(&self, _: &Self) -> bool {
        false
    }
}

#[test]
fn serialization_failure_is_terminal_and_publishes_nothing() {
    let (mut session, mut network) = Rollback::online(A, A, [B], Options::default()).unwrap();
    let failure = session.advance_tick([], || Unencodable).unwrap_err();
    assert_eq!(
        failure,
        AdvanceError::SessionFailed(SessionFailure::InputSerializationFailed)
    );
    assert_eq!(
        session
            .advance_tick([], || panic!("a failed session asked for another sample"))
            .unwrap_err(),
        failure
    );
    assert!(network.pop_datagram().is_none());
    assert!(session.local_input(Tick(0)).is_none());
}

#[test]
#[should_panic(expected = "checksum for snapshot 9")]
fn an_unrequested_checksum_is_a_programming_error() {
    new().submit_checksum(Tick(9), 0);
}

#[test]
#[should_panic(expected = "checksum for snapshot 2")]
fn a_different_snapshot_cannot_satisfy_a_checksum_request() {
    let mut session = new();
    session.requested.insert(Tick(1), None);
    session.submit_checksum(Tick(2), 0);
}

#[hegel::test]
fn buffered_input_iteration_starts_at_the_requested_tick(tc: TestCase) {
    let delay = tc.draw(gs::integers::<u32>().max_value(127));
    let since = tc.draw(gs::integers::<u32>().max_value(150));
    let mut session = Rollback::offline(
        A,
        Options {
            max_prediction: 0,
            ..Default::default()
        },
    )
    .unwrap();
    session.set_target_input_delay(delay).unwrap();
    for value in 1..=12 {
        session
            .advance_tick([], || Byte(value))
            .unwrap()
            .batch
            .unwrap();
    }

    // Even with rollback disabled, the session keeps the last simulated
    // input and any delayed controls assigned to future ticks.
    let expected = (since.max(11)..12 + delay).map(|tick| {
        let value = (tick + 1).saturating_sub(delay) as u8;
        (Tick(tick), Byte(value))
    });
    assert!(
        session
            .local_inputs_since(Tick(since))
            .map(|(tick, input)| (tick, input.clone()))
            .eq(expected)
    );
}

#[test]
fn offline_never_serializes_a_sample_or_its_padding() {
    let mut r = Rollback::offline(A, Options::default()).unwrap();
    r.set_target_input_delay(127).unwrap();
    let attempt = r.advance_tick([], || Unencodable).unwrap();
    assert!(attempt.assignments.is_none());
    assert!(attempt.batch.is_some());
    assert_eq!(r.local_inputs_since(Tick::ZERO).count(), 128);
    assert!(r.take_progress().unwrap().is_none());
}

#[test]
fn delayed_end_and_input_runs_are_reconciled_together() {
    let c = ClientId(5);
    let d = ClientId(6);
    let (mut r, _) = Rollback::online(A, A, [B, c, d], Options::default()).unwrap();
    for _ in 0..3 {
        r.advance_tick([], Byte::default).unwrap().batch.unwrap();
    }
    let updates = [
        NetworkUpdate::Inputs {
            client: B,
            start: Tick(0),
            values: vec![Byte(0), Byte(0)],
        },
        NetworkUpdate::Inputs {
            client: d,
            start: Tick(0),
            values: vec![Byte(0)],
        },
        NetworkUpdate::Left {
            client: d,
            end: Tick(1),
        },
        NetworkUpdate::Inputs {
            client: c,
            start: Tick(0),
            values: vec![Byte(0)],
        },
        NetworkUpdate::Left {
            client: c,
            end: Tick(1),
        },
        NetworkUpdate::Inputs {
            client: B,
            start: Tick(2),
            values: vec![Byte(7), Byte(8)],
        },
    ];
    let batch = r
        .advance_tick(updates, Byte::default)
        .unwrap()
        .batch
        .unwrap();
    assert_eq!(batch.start, Tick(1));
    assert_eq!(
        batch.steps[0].inputs.membership_changes,
        [MembershipChange::Left(c), MembershipChange::Left(d)]
    );
    assert_eq!(batch.steps[1].inputs.clients[0].input, Byte(7));
    assert_eq!(batch.steps[2].inputs.clients[0].input, Byte(8));
    assert_eq!(r.confirmed_until(), Tick(4));
    assert!(!r.waiting_for_input(c));
}

#[test]
fn invalid_updates_latch_before_sampling_and_ignore_late_results() {
    for updates in [
        vec![NetworkUpdate::Inputs {
            client: B,
            start: Tick(1),
            values: vec![Byte(1)],
        }],
        vec![NetworkUpdate::Inputs {
            client: B,
            start: Tick(0),
            values: vec![],
        }],
        vec![NetworkUpdate::Left {
            client: A,
            end: Tick(0),
        }],
        vec![NetworkUpdate::Left {
            client: ClientId(404),
            end: Tick(0),
        }],
        vec![NetworkUpdate::Left {
            client: B,
            end: Tick(1),
        }],
        vec![
            NetworkUpdate::Left {
                client: B,
                end: Tick(0),
            },
            NetworkUpdate::Inputs {
                client: B,
                start: Tick(0),
                values: vec![Byte(2)],
            },
        ],
    ] {
        let mut r = new();
        let cause = AdvanceError::SessionFailed(SessionFailure::InvalidHandoff);
        assert_eq!(
            r.advance_tick(updates, || unreachable!()).unwrap_err(),
            cause
        );
        assert_eq!(r.submit_checksum(Tick(0), 5), None);
        assert_eq!(r.take_progress().unwrap_err(), cause);
        assert_eq!(r.advance_tick([], || unreachable!()).unwrap_err(), cause);
    }
}

#[test]
fn pending_checksum_does_not_drop_the_inbox_or_publish_a_prediction() {
    let options = Options {
        checksum_interval: Some(NonZeroU32::MIN),
        sync_test: SyncTest::Replay {
            distance: NonZeroU16::new(32).unwrap(),
            verify: true,
        },
        ..Options::default()
    };
    let (mut r, _) = Rollback::online(A, A, [B], options).unwrap();
    let first = r.advance_tick([], Byte::default).unwrap();
    assert!(first.batch.unwrap().steps[0].needs_checksum);
    assert_eq!(
        r.take_progress().unwrap_err(),
        AdvanceError::MissingChecksum(Tick(1))
    );

    let updates = [NetworkUpdate::Inputs {
        client: B,
        start: Tick(0),
        values: vec![Byte(9), Byte(4)],
    }];
    assert_eq!(
        r.advance_tick(updates, || unreachable!()).unwrap_err(),
        AdvanceError::MissingChecksum(Tick(1))
    );
    assert_eq!(r.submit_checksum(Tick(1), 10), None);
    let LocalUpdate(Submission::Progress { next, checksums }) = r.take_progress().unwrap().unwrap()
    else {
        panic!()
    };
    assert_eq!(next, Tick(1));
    assert!(checksums.is_empty());

    let corrected = r.advance_tick([], Byte::default).unwrap().batch.unwrap();
    assert_eq!(corrected.start, Tick(0));
    assert_eq!(corrected.steps[0].inputs.clients[0].input, Byte(9));
    assert_eq!(r.submit_checksum(Tick(1), 11), None);
    assert_eq!(r.submit_checksum(Tick(2), 12), None);
    assert_eq!(r.confirmed_until(), Tick::ZERO);
    let LocalUpdate(Submission::Progress { next, checksums }) = r.take_progress().unwrap().unwrap()
    else {
        panic!()
    };
    assert_eq!(next, Tick(2));
    assert_eq!(checksums, [(Tick(1), 11), (Tick(2), 12)]);
    assert!(r.take_progress().unwrap().is_none());
}

#[test]
fn empty_attempt_can_publish_undrained_checksums_once() {
    let options = Options {
        checksum_interval: Some(NonZeroU32::MIN),
        max_prediction: 0,
        ..Options::default()
    };
    let (mut r, _) = Rollback::online(A, A, [B], options).unwrap();
    let updates = [NetworkUpdate::Inputs {
        client: B,
        start: Tick::ZERO,
        values: vec![Byte(0)],
    }];
    r.advance_tick(updates, Byte::default)
        .unwrap()
        .batch
        .unwrap();
    assert!(r.submit_checksum(Tick(1), 37).is_none());
    assert!(r.advance_tick([], Byte::default).unwrap().batch.is_none());
    let LocalUpdate(Submission::Progress { next, checksums }) = r.take_progress().unwrap().unwrap()
    else {
        panic!()
    };
    assert_eq!(next, Tick(1));
    assert_eq!(checksums, [(Tick(1), 37)]);
    assert!(
        r.advance_tick([], || unreachable!())
            .unwrap()
            .batch
            .is_none()
    );
    assert!(r.take_progress().unwrap().is_none());
}

#[test]
fn a_full_prediction_window_settles_in_one_progress_message() {
    let options = Options {
        max_prediction: 127,
        checksum_interval: Some(NonZeroU32::MIN),
        ..Options::default()
    };
    let (mut r, _) = Rollback::online(A, A, [B], options).unwrap();
    for n in 1..=127 {
        r.advance_tick([], Byte::default).unwrap().batch.unwrap();
        r.submit_checksum(Tick(n), n.into());
        let LocalUpdate(Submission::Progress { checksums, .. }) =
            r.take_progress().unwrap().unwrap()
        else {
            panic!()
        };
        assert!(checksums.is_empty());
    }

    let updates = [NetworkUpdate::Inputs {
        client: B,
        start: Tick(0),
        values: vec![Byte(0); 128],
    }];
    let batch = r
        .advance_tick(updates, Byte::default)
        .unwrap()
        .batch
        .unwrap();
    assert_eq!(batch.start, Tick(127));
    r.submit_checksum(Tick(128), 128);
    let LocalUpdate(Submission::Progress { checksums, .. }) = r.take_progress().unwrap().unwrap()
    else {
        panic!()
    };
    assert!(
        checksums
            .into_iter()
            .eq((1..=128).map(|n| (Tick(n), n.into())))
    );
}
