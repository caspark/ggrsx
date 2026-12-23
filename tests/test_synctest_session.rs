mod stubs;
mod stubs_enum;

use ggrsx::{DelayReduction, GgrsError, GgrsRequest, SessionBuilder};
use stubs::{StubConfig, StubInput};

#[test]
fn test_create_session() {
    assert!(SessionBuilder::<StubConfig>::new()
        .start_synctest_session()
        .is_ok());
}

#[test]
fn test_advance_frame_no_rollbacks() -> Result<(), GgrsError> {
    let check_distance = 0;
    let mut stub = stubs::GameStub::new();
    let mut sess = SessionBuilder::new()
        .with_check_distance(check_distance)
        .start_synctest_session()?;

    for i in 0..200 {
        sess.add_local_input(0, StubInput { inp: i })?;
        sess.add_local_input(1, StubInput { inp: i })?;
        let requests = sess.advance_frame()?;
        assert_eq!(requests.len(), 1); // only advance
        stub.handle_requests(requests);
        assert_eq!(stub.gs.frame, i as i32 + 1); // frame should have advanced
    }

    Ok(())
}

#[test]
fn test_advance_frame_with_rollbacks() -> Result<(), GgrsError> {
    let check_distance = 2;
    let mut stub = stubs::GameStub::new();
    let mut sess = SessionBuilder::new()
        .with_check_distance(check_distance)
        .start_synctest_session()?;

    for i in 0..200 {
        sess.add_local_input(0, StubInput { inp: i as u32 })?;
        sess.add_local_input(1, StubInput { inp: i as u32 })?;
        let requests = sess.advance_frame()?;
        if i <= check_distance {
            assert_eq!(requests.len(), 2); // save, advance
            assert!(matches!(requests[0], GgrsRequest::SaveGameState { .. }));
            assert!(matches!(requests[1], GgrsRequest::AdvanceFrame { .. }));
        } else {
            assert_eq!(requests.len(), 6); // load, advance, save, advance, save, advance
            assert!(matches!(requests[0], GgrsRequest::LoadGameState { .. })); // rollback
            assert!(matches!(requests[1], GgrsRequest::AdvanceFrame { .. })); // rollback
            assert!(matches!(requests[2], GgrsRequest::SaveGameState { .. })); // rollback
            assert!(matches!(requests[3], GgrsRequest::AdvanceFrame { .. })); // rollback
            assert!(matches!(requests[4], GgrsRequest::SaveGameState { .. }));
            assert!(matches!(requests[5], GgrsRequest::AdvanceFrame { .. }));
        }

        stub.handle_requests(requests);
        assert_eq!(stub.gs.frame, i as i32 + 1); // frame should have advanced
    }

    Ok(())
}

#[test]
fn delayed_local_input_can_be_inspected_at_its_assigned_frame() -> Result<(), GgrsError> {
    let mut sess =
        SessionBuilder::<StubConfig>::new().with_input_delay(2).start_synctest_session()?;

    sess.add_local_input(0, StubInput { inp: 42 })?;
    sess.add_local_input(1, StubInput { inp: 84 })?;
    sess.advance_frame()?;

    assert_eq!(sess.input_delay(0), Some(2));
    assert_eq!(sess.local_input_for_frame(0, 0).map(|input| input.inp), Some(0));
    assert_eq!(sess.local_input_for_frame(0, 1).map(|input| input.inp), Some(0));
    assert_eq!(sess.local_input_for_frame(0, 2).map(|input| input.inp), Some(42));
    assert_eq!(sess.local_input_for_frame(0, 3).map(|input| input.inp), None);

    Ok(())
}

#[test]
fn immediate_reduction_overrides_a_pending_target_without_replacing_buffered_inputs() -> Result<(), GgrsError> {
    let mut session = SessionBuilder::<StubConfig>::new()
        .with_num_players(1)?
        .with_input_delay(2)
        .with_check_distance(0)
        .start_synctest_session()?;

    // The default predictor cannot assume that identical samples are redundant.
    // Switching policy must keep both sevens and discard only the overlapping submissions.
    let mut played = Vec::new();
    for (frame, inp) in [7, 7, 8, 9, 10].into_iter().enumerate() {
        if frame == 1 {
            session.set_input_delay(0, 0, DelayReduction::WhenSkippable)?;
        } else if frame == 2 {
            assert_eq!(session.target_input_delay(0), Some(0));
            assert_eq!(session.input_delay(0), Some(2));
            session.set_input_delay(0, 0, DelayReduction::Immediate)?;
        }
        session.add_local_input(0, StubInput { inp })?;
        for request in session.advance_frame()? {
            if let GgrsRequest::AdvanceFrame { inputs } = request {
                played.push(inputs[0].0.inp);
            }
        }
    }
    assert_eq!(played, [0, 0, 7, 7, 10]);
    Ok(())
}

#[test]
fn delayed_local_input_remains_inspectable_after_queue_wraparound() -> Result<(), GgrsError> {
    let mut sess = SessionBuilder::<StubConfig>::new()
        .with_input_delay(3)
        .with_check_distance(0)
        .start_synctest_session()?;

    for frame in 0..180 {
        sess.add_local_input(0, StubInput { inp: frame })?;
        sess.add_local_input(1, StubInput { inp: frame })?;
        sess.advance_frame()?;
    }

    for frame in 179..=182 {
        assert_eq!(
            sess.local_input_for_frame(0, frame).map(|input| input.inp),
            Some((frame - 3) as u32),
        );
    }

    Ok(())
}

#[test]
fn test_advance_frames_with_delayed_input() -> Result<(), GgrsError> {
    let check_distance = 7;
    let mut stub = stubs::GameStub::new();
    let mut sess = SessionBuilder::new()
        .with_check_distance(check_distance)
        .with_input_delay(2)
        .start_synctest_session()?;

    for i in 0..200 {
        sess.add_local_input(0, StubInput { inp: i })?;
        sess.add_local_input(1, StubInput { inp: i })?;
        let requests = sess.advance_frame()?;
        stub.handle_requests(requests);
        assert_eq!(stub.gs.frame, i as i32 + 1); // frame should have advanced
    }

    Ok(())
}

#[test]
fn test_max_prediction_beyond_frame_limit_is_rejected() {
    let result = SessionBuilder::<StubConfig>::new()
        .with_max_prediction_window(i32::MAX as usize + 1)
        .start_synctest_session();
    assert!(matches!(result, Err(GgrsError::InvalidRequest { .. })));
}

#[test]
fn test_builder_sparse_saving_errors_for_synctest() {
    let result = SessionBuilder::<StubConfig>::new()
        .with_sparse_saving_mode(true)
        .start_synctest_session();
    assert!(matches!(result, Err(GgrsError::InvalidRequest { .. })));
}

#[test]
fn test_create_session_single_player() -> Result<(), GgrsError> {
    let mut stub = stubs::GameStub1P::new();
    let mut sess = SessionBuilder::<StubConfig>::new()
        .with_num_players(1)?
        .start_synctest_session()?;

    for i in 0..20 {
        sess.add_local_input(0, StubInput { inp: i })?;
        let requests = sess.advance_frame()?;
        stub.handle_requests(requests);
        assert_eq!(stub.gs.frame, i as i32 + 1);
    }

    Ok(())
}

#[test]
fn test_advance_frame_check_distance_one() -> Result<(), GgrsError> {
    let check_distance = 1;
    let mut stub = stubs::GameStub::new();
    let mut sess = SessionBuilder::new()
        .with_check_distance(check_distance)
        .start_synctest_session()?;

    for i in 0..20 {
        sess.add_local_input(0, StubInput { inp: i as u32 })?;
        sess.add_local_input(1, StubInput { inp: i as u32 })?;
        let requests = sess.advance_frame()?;

        if i <= check_distance {
            // not yet far enough to trigger a rollback
            assert_eq!(requests.len(), 2, "frame {i}: expected [Save, Advance]");
            assert!(matches!(requests[0], GgrsRequest::SaveGameState { .. }));
            assert!(matches!(requests[1], GgrsRequest::AdvanceFrame { .. }));
        } else {
            // rollback 1 frame + re-advance + save + advance
            assert_eq!(
                requests.len(),
                4,
                "frame {i}: expected [Load, Advance, Save, Advance]"
            );
            assert!(matches!(requests[0], GgrsRequest::LoadGameState { .. }));
            assert!(matches!(requests[1], GgrsRequest::AdvanceFrame { .. }));
            assert!(matches!(requests[2], GgrsRequest::SaveGameState { .. }));
            assert!(matches!(requests[3], GgrsRequest::AdvanceFrame { .. }));
        }

        stub.handle_requests(requests);
        assert_eq!(stub.gs.frame, i as i32 + 1);
    }

    Ok(())
}

#[test]
fn test_state_is_deterministic() -> Result<(), GgrsError> {
    // Two independent sessions with the same inputs must reach the same final state,
    // verifying that save/load/advance is fully deterministic.
    let mut stub_a = stubs::GameStub::new();
    let mut sess_a = SessionBuilder::new()
        .with_check_distance(2)
        .start_synctest_session()?;

    let mut stub_b = stubs::GameStub::new();
    let mut sess_b = SessionBuilder::new()
        .with_check_distance(2)
        .start_synctest_session()?;

    for i in 0..100u32 {
        let inp = StubInput { inp: i % 7 }; // non-trivial pattern

        sess_a.add_local_input(0, inp)?;
        sess_a.add_local_input(1, inp)?;
        stub_a.handle_requests(sess_a.advance_frame()?);

        sess_b.add_local_input(0, inp)?;
        sess_b.add_local_input(1, inp)?;
        stub_b.handle_requests(sess_b.advance_frame()?);
    }

    assert_eq!(stub_a.gs.frame, stub_b.gs.frame);
    assert_eq!(stub_a.gs.state, stub_b.gs.state);

    Ok(())
}

#[test]
#[should_panic]
fn test_advance_frames_with_random_checksums() {
    let mut stub = stubs::RandomChecksumGameStub::new();
    let mut sess = SessionBuilder::new()
        .with_input_delay(2)
        .start_synctest_session()
        .unwrap();

    for i in 0..200 {
        sess.add_local_input(0, StubInput { inp: i }).unwrap();
        sess.add_local_input(1, StubInput { inp: i }).unwrap();
        let requests = sess.advance_frame().unwrap(); // this should give a MismatchedChecksum error
        stub.handle_requests(requests);
        assert_eq!(stub.gs.frame, i as i32 + 1);
    }
}
