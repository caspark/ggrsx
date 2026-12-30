use super::*;
use hegel::{TestCase, generators as gs};
use serde::{Deserialize, Serialize};
use std::num::{NonZeroU16, NonZeroU32};

#[derive(Serialize, Deserialize, Default, Debug, Clone, PartialEq)]
pub(crate) struct Byte(pub u8);

impl Input for Byte {
    fn predict(&self) -> Self {
        Self(self.0.wrapping_add(1))
    }

    fn pad(&self) -> Self {
        self.clone()
    }

    fn can_skip(&self, prev: &Self) -> bool {
        self == prev
    }
}

pub(crate) const A: ClientId = ClientId(101);
pub(crate) const B: ClientId = ClientId(42);

#[hegel::test]
fn tick_arithmetic_matches_wide_integers(tc: TestCase) {
    let a = tc.draw(gs::integers::<u32>());
    let b = tc.draw(gs::integers::<u32>());

    assert_eq!(Tick(a) - Tick(b), i64::from(a) - i64::from(b));
    assert_eq!(Tick(a).checked_sub(b), a.checked_sub(b).map(Tick));
    let mut range = Tick(a).ticks_until(Tick(b));
    assert_eq!(range.len(), b.saturating_sub(a) as usize);
    if a < b {
        assert_eq!(range.next_back(), Some(Tick(b - 1)));
    }
    let sum = u64::from(a) + u64::from(b);

    assert_eq!(
        Tick(a).checked_add(b),
        u32::try_from(sum).map(Tick).map_err(|_| TickExhausted)
    );
}

#[hegel::test]
fn valid_limits_and_roster(tc: TestCase) {
    let distance = tc.draw(gs::integers::<u16>());
    let verify = tc.draw(gs::booleans());
    let options = Options {
        joining: None,
        max_prediction: tc.draw(gs::integers::<u32>().max_value(128)),
        sync_test: NonZeroU16::new(distance).map_or(SyncTest::Disabled, |distance| {
            SyncTest::Replay { distance, verify }
        }),
        checksum_interval: NonZeroU32::new(tc.draw(gs::integers::<u32>())),
        target_bytes: tc.draw(gs::integers::<u16>()) as usize,
        max_bytes: tc.draw(gs::integers::<u32>().max_value(65536)) as usize,
    };
    let session = Rollback::<Byte>::offline(A, options);

    let valid = options.max_prediction < 128
        && (64..=options.max_bytes).contains(&options.target_bytes)
        && options.max_bytes < 65536;
    if !valid {
        let error = session
            .err()
            .expect("invalid options must reject session creation");
        match error {
            SessionCreationError::PredictionWindowTooLarge(ticks) => assert!(ticks > 127),
            SessionCreationError::InvalidPacketLimits {
                target_bytes,
                max_bytes,
            } => {
                assert!(target_bytes < 64 || target_bytes > max_bytes || max_bytes > 65535);
            }
            SessionCreationError::InvalidJoinLimits => panic!("offline play needs no archive"),
            SessionCreationError::UnknownAuthority(_) => panic!("missing local authority"),
            SessionCreationError::DuplicateClient(id) => {
                panic!("unexpected duplicate {id:?} in an offline session")
            }
        }
        return;
    }

    let mut session = session.unwrap();

    assert_eq!(session.options().max_prediction, options.max_prediction);
    assert_eq!(
        session.rollback_window(),
        options.max_prediction.max(u32::from(distance)) as usize
    );
    assert_eq!(
        session.required_snapshot_count(),
        session.rollback_window() + 1
    );
    let attempt = session.advance_tick([], Byte::default).unwrap();
    assert!(attempt.assignments.is_none());
    for step in attempt.batch.unwrap().steps {
        if step.needs_checksum {
            assert!(session.submit_checksum(step.snapshot_tick, 7).is_none());
        }
    }
    assert!(session.take_progress().unwrap().is_none());
}

#[hegel::test]
fn sorted_unique_machine_ids(tc: TestCase) {
    let ids = tc.draw(gs::vecs(gs::integers::<u64>()).max_size(16));

    let mut expected = ids.iter().copied().map(ClientId).collect::<Vec<_>>();
    expected.extend([ClientId(0), ClientId(u64::MAX)]);
    let reversed = expected.iter().copied().rev().collect::<Vec<_>>();
    expected.push(A);
    expected.sort();
    expected.dedup();

    let result = Rollback::online(A, A, reversed, Options::default());
    if expected.len() != ids.len() + 3 {
        assert!(matches!(
            result,
            Err(SessionCreationError::DuplicateClient(_))
        ));
        return;
    }
    let batch = result
        .unwrap()
        .0
        .advance_tick([], Byte::default)
        .unwrap()
        .batch
        .unwrap();

    assert_eq!(
        batch.steps[0]
            .inputs
            .clients
            .iter()
            .map(|c| c.client)
            .collect::<Vec<_>>(),
        expected
    );
}

#[hegel::test]
fn unknown_authority_cannot_start_a_session(tc: TestCase) {
    let id = ClientId(tc.draw(gs::integers::<u64>()));
    let result = Rollback::<Byte>::online(A, id, [B], Options::default());
    if id == A || id == B {
        assert!(result.is_ok());
    } else {
        assert_eq!(
            result.err(),
            Some(SessionCreationError::UnknownAuthority(id))
        );
    }
}
