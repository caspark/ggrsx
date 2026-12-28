use ggrsx::*;
use serde::{Deserialize, Serialize};

#[derive(Default, Clone, Debug, PartialEq, Serialize, Deserialize)]
struct Sample {
    held: bool,
    command: Option<String>,
}

impl Input for Sample {
    fn predict(&self) -> Self {
        Self {
            held: self.held,
            command: None,
        }
    }

    fn pad(&self) -> Self {
        self.predict()
    }

    fn can_skip(&self, prev: &Self) -> bool {
        self.command.is_none() && self.held == prev.held
    }
}

fn action() -> Sample {
    Sample {
        held: true,
        command: Some("run".into()),
    }
}

#[test]
fn padded_commands_and_edges() {
    let mut session = Session::new(ClientId(9), ClientId(9), [], Default::default()).unwrap();
    session.set_target_input_delay(2).unwrap();
    session.advance_tick(action).unwrap();
    session.set_target_input_delay(4).unwrap();
    session.advance_tick(action).unwrap();
    for (t, v) in [
        Sample::default(),
        Sample::default(),
        action(),
        action().pad(),
        action().pad(),
        action(),
    ]
    .into_iter()
    .enumerate()
    {
        assert_eq!(session.local_input(Tick(t as u32)), Some(&v));
    }
    session.set_target_input_delay(0).unwrap();
    session.advance_tick(action).unwrap();
    session.advance_tick(Sample::default).unwrap();

    assert_eq!(session.effective_input_delay(), 4);
    session.advance_tick(Sample::default).unwrap();

    assert_eq!(session.effective_input_delay(), 3);
}

#[test]
fn stalled_retries_do_not_sample_or_retarget() {
    let mut s = Session::new(
        ClientId(9),
        ClientId(1),
        [ClientId(1)],
        Options {
            max_prediction: 0,
            ..Default::default()
        },
    )
    .unwrap();

    assert!(s.advance_tick(action).unwrap().is_none());
    s.set_target_input_delay(4).unwrap();

    assert!(s.advance_tick(|| unreachable!()).unwrap().is_none());
    assert_eq!(s.effective_input_delay(), 0);
    let mut peer = Session::new(
        ClientId(1),
        ClientId(1),
        [ClientId(9)],
        Options {
            max_prediction: 0,
            ..Default::default()
        },
    )
    .unwrap();
    peer.advance_tick(Sample::default).unwrap();
    s.receive_datagram(
        std::time::Duration::ZERO,
        ClientId(1),
        &peer.pop_datagram().unwrap().bytes,
    );
    let values = s.advance_tick(|| unreachable!()).unwrap().unwrap();

    assert_eq!(values.steps[0].inputs.clients[0].client, ClientId(1));
    assert_eq!(values.steps[0].inputs.clients[1].input, action());
}

#[test]
fn hard_limit_includes_headers_but_a_single_record_may_exceed_the_target() {
    let options = Options {
        target_bytes: 64,
        max_bytes: 256,
        ..Default::default()
    };

    let mut s = Session::new(ClientId(1), ClientId(1), [ClientId(9)], options).unwrap();
    let input = |size| Sample {
        held: true,
        command: Some("a".repeat(size)),
    };
    s.advance_tick(|| input(160)).unwrap().unwrap();

    let packet = s.pop_datagram().unwrap();

    assert!((65..=256).contains(&packet.bytes.len()));
    assert!(matches!(
        s.advance_tick(|| input(700)),
        Err(AdvanceError::SessionFailed(SessionFailure::InputTooLarge))
    ));
}

#[test]
fn restore_out_of_order_records_in_a_single_pass() {
    let options = Options {
        target_bytes: 64,
        max_bytes: 256,
        ..Default::default()
    };

    let mut sender = Session::new(ClientId(1), ClientId(1), [ClientId(9)], options).unwrap();

    let mut receiver =
        Session::<Sample>::new(ClientId(9), ClientId(1), [ClientId(1)], options).unwrap();
    for i in 0..5 {
        sender
            .advance_tick(|| Sample {
                held: true,
                command: Some(format!("{i}").repeat(90)),
            })
            .unwrap()
            .unwrap();
    }
    let packets: Vec<_> = std::iter::from_fn(|| sender.pop_datagram()).collect();

    assert_eq!(packets.len(), 5);
    for packet in packets.iter().rev() {
        receiver.receive_datagram(std::time::Duration::ZERO, ClientId(1), &packet.bytes);
    }

    assert_eq!(receiver.inputs_known_until(), Tick(0));
    for i in 0..5 {
        let batch = receiver.advance_tick(Sample::default).unwrap().unwrap();

        assert_eq!(
            batch.steps[0].inputs.clients[0].input.command,
            Some(format!("{i}").repeat(90))
        );
    }
}

#[hegel::test]
fn failed_delay_fill_never_sends_partial_input(tc: hegel::TestCase) {
    use hegel::generators as gs;
    let delay = tc.draw(gs::integers::<u32>().min_value(1).max_value(127));

    let mut s = Session::new(
        ClientId(1),
        ClientId(1),
        [ClientId(2)],
        Options {
            max_bytes: 64,
            target_bytes: 64,
            ..Default::default()
        },
    )
    .unwrap();
    s.set_target_input_delay(delay).unwrap();
    s.handle_timeout(std::time::Duration::ZERO);
    // Discard the first timing probe so only input packets remain.
    s.pop_datagram().unwrap();
    let oversized = Sample {
        held: true,
        command: Some("x".repeat(256)),
    };

    assert!(matches!(
        s.advance_tick(|| oversized),
        Err(AdvanceError::SessionFailed(SessionFailure::InputTooLarge))
    ));

    assert_eq!(s.local_input(Tick(0)), None);
    assert!(s.pop_datagram().is_none());
}

#[test]
fn resume_large_reordered_inputs_at_the_next_deadline() {
    use std::time::Duration;

    let mut a = Session::new(ClientId(1), ClientId(1), [ClientId(2)], Options::default()).unwrap();

    let mut b = Session::<Sample>::new(ClientId(2), ClientId(1), [ClientId(1)], Options::default())
        .unwrap();
    let command = Sample {
        held: true,
        command: Some("\0".repeat(5 * 1024 * 1024)),
    };

    // Both inputs compress well, but expanding them together would exceed
    // the limit for one call. Deliver them in reverse order and then stop
    // sending. The next timer check must finish decoding the second input.
    a.advance_tick(|| command.clone()).unwrap();
    a.advance_tick(|| command.clone()).unwrap();
    let first = a.pop_datagram().unwrap();
    let second = a.pop_datagram().unwrap();
    b.handle_timeout(Duration::ZERO);
    assert!(!b.receive_datagram(Duration::ZERO, ClientId(1), &second.bytes));
    assert_eq!(b.network_stats(ClientId(1)).unwrap().last_received, None);
    assert!(b.receive_datagram(Duration::ZERO, ClientId(1), &first.bytes));

    assert_eq!(b.next_timeout(), Some(Duration::ZERO));
    b.handle_timeout(Duration::from_millis(1));
    assert_eq!(
        b.network_stats(ClientId(1)).unwrap().last_received,
        Some(Duration::ZERO)
    );

    assert!(b.next_timeout().unwrap() > Duration::ZERO);

    for _ in 0..2 {
        let batch = b.advance_tick(Sample::default).unwrap().unwrap();

        assert_eq!(batch.steps[0].inputs.clients[0].input, command);
        assert_eq!(b.confirmed_until(), b.next_tick());
    }
}
