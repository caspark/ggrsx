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
    let mut session = Session::new(ClientId(9), [], Default::default()).unwrap();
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
        [ClientId(9)],
        Options {
            max_prediction: 0,
            ..Default::default()
        },
    )
    .unwrap();
    peer.advance_tick(Sample::default).unwrap();
    s.receive(
        std::time::Duration::ZERO,
        ClientId(1),
        &peer.pop_outgoing().unwrap().bytes,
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

    let mut s = Session::new(ClientId(1), [ClientId(9)], options).unwrap();
    let input = |size| Sample {
        held: true,
        command: Some("a".repeat(size)),
    };
    s.advance_tick(|| input(160)).unwrap().unwrap();

    let packet = s.pop_outgoing().unwrap();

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

    let mut sender = Session::new(ClientId(1), [ClientId(9)], options).unwrap();

    let mut receiver = Session::<Sample>::new(ClientId(9), [ClientId(1)], options).unwrap();
    for i in 0..5 {
        sender
            .advance_tick(|| Sample {
                held: true,
                command: Some(format!("{i}").repeat(90)),
            })
            .unwrap()
            .unwrap();
    }
    let packets: Vec<_> = std::iter::from_fn(|| sender.pop_outgoing()).collect();

    assert_eq!(packets.len(), 5);
    for packet in packets.iter().rev() {
        receiver.receive(std::time::Duration::ZERO, ClientId(1), &packet.bytes);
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

/// First work out which controls each client should play using only the
/// sample sequence and requested delays. Then check that all three games
/// produce those inputs despite packet loss and different local delays.
#[hegel::test]
fn three_clients_with_changing_delay(tc: hegel::TestCase) {
    use hegel::generators as gs;
    use std::{collections::BTreeMap, time::Duration};
    let script = tc.draw(gs::vecs(gs::integers::<u8>()).min_size(3).max_size(100));
    let traffic = tc.draw(gs::vecs(gs::integers::<u8>()).max_size(200));

    let mut decisions = traffic.into_iter();
    let ids = [ClientId(4), ClientId(81), ClientId(999)];

    let options = Options {
        max_prediction: tc.draw(gs::integers::<u32>().max_value(8)),
        target_bytes: 64,
        ..Default::default()
    };

    let mut sessions =
        ids.map(|id| Session::new(id, ids.into_iter().filter(|&x| x != id), options).unwrap());
    let plan = |client: usize, n: usize| {
        let code = script[(client + 3 * n) % script.len()];
        let delay = (code as usize % 12) as u32;
        (
            delay,
            Sample {
                held: code & 64 != 0,
                command: (code & 32 != 0).then(|| "fire".to_string()),
            },
        )
    };

    let reference: Vec<_> = (0..3)
        .map(|i| {
            let mut values = vec![];
            for n in 0..256 {
                let (target, input) = plan(i, n);
                let desired = n + target as usize;
                let held = values.last().is_some_and(|last: &Sample| last.held);
                if values.len() > desired && input.command.is_none() && held == input.held {
                    continue;
                }
                while values.len() < desired {
                    values.push(Sample {
                        held,
                        command: None,
                    });
                }
                values.push(input);
            }
            values
        })
        .collect();

    let mut world: [Vec<Vec<Sample>>; 3] = Default::default();
    let mut samples = [0; 3];
    let mut delivered = [0; 3];

    let mut packets = BTreeMap::<Duration, Vec<(usize, ClientId, Vec<u8>)>>::new();
    let mut next_input = [Duration::ZERO; 3];

    for _ in 0..4000 {
        let now = next_input
            .iter()
            .copied()
            .chain(sessions.iter().filter_map(Session::next_timeout))
            .chain(packets.keys().next().copied())
            .min()
            .unwrap();

        for (index, sender, bytes) in packets.remove(&now).unwrap_or_default() {
            sessions[index].receive(now, sender, &bytes);
        }

        for (i, s) in sessions.iter_mut().enumerate() {
            if s.next_timeout().is_some_and(|t| t <= now) {
                s.handle_timeout(now);
            }

            assert!(s.pop_event().unwrap().is_none());

            if next_input[i] == now {
                next_input[i] += Duration::from_millis(15 + i as u64);
                let (target, input) = plan(i, samples[i]);
                s.set_target_input_delay(target).unwrap();
                if let Some(batch) = s
                    .advance_tick(|| {
                        samples[i] += 1;
                        input
                    })
                    .unwrap()
                {
                    world[i].truncate(batch.start.0 as usize);
                    for step in batch.steps {
                        world[i].push(step.inputs.clients.into_iter().map(|c| c.input).collect());
                    }
                }

                while delivered[i] < (s.confirmed_until().0 as usize).min(90) {
                    let n = delivered[i];
                    for (j, stream) in reference.iter().enumerate() {
                        assert_eq!(world[i][n][j], stream[n]);
                    }
                    delivered[i] += 1;
                }
            }

            while let Some(packet) = s.pop_outgoing() {
                let dest = ids.iter().position(|&id| id == packet.destination).unwrap();
                let code = decisions.next().unwrap_or(1);
                if code.is_multiple_of(5) {
                    continue;
                }
                if code.is_multiple_of(7) {
                    packets
                        .entry(now + Duration::from_millis(2))
                        .or_default()
                        .push((dest, ids[i], packet.bytes.clone()));
                }
                packets
                    .entry(now + Duration::from_millis(1 + code as u64))
                    .or_default()
                    .push((dest, ids[i], packet.bytes));
            }
        }

        if delivered == [90; 3] {
            return;
        }
    }
    panic!("did not recover after finite loss: {delivered:?}");
}

#[hegel::test]
fn failed_delay_fill_never_sends_partial_input(tc: hegel::TestCase) {
    use hegel::generators as gs;
    let delay = tc.draw(gs::integers::<u32>().min_value(1).max_value(127));

    let mut s = Session::new(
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
    s.pop_outgoing().unwrap();
    let oversized = Sample {
        held: true,
        command: Some("x".repeat(256)),
    };

    assert!(matches!(
        s.advance_tick(|| oversized),
        Err(AdvanceError::SessionFailed(SessionFailure::InputTooLarge))
    ));

    assert_eq!(s.local_input(Tick(0)), None);
    assert!(s.pop_outgoing().is_none());
}

#[test]
fn resume_large_reordered_inputs_at_the_next_deadline() {
    use std::time::Duration;

    let mut a = Session::new(ClientId(1), [ClientId(2)], Options::default()).unwrap();

    let mut b = Session::<Sample>::new(ClientId(2), [ClientId(1)], Options::default()).unwrap();
    let command = Sample {
        held: true,
        command: Some("\0".repeat(5 * 1024 * 1024)),
    };

    // Both inputs compress well, but expanding them together would exceed
    // the limit for one call. Deliver them in reverse order and then stop
    // sending. The next timer check must finish decoding the second input.
    a.advance_tick(|| command.clone()).unwrap();
    a.advance_tick(|| command.clone()).unwrap();
    let first = a.pop_outgoing().unwrap();
    let second = a.pop_outgoing().unwrap();
    b.handle_timeout(Duration::ZERO);
    b.receive(Duration::ZERO, ClientId(1), &second.bytes);
    b.receive(Duration::ZERO, ClientId(1), &first.bytes);

    assert_eq!(b.next_timeout(), Some(Duration::ZERO));
    b.handle_timeout(Duration::ZERO);

    assert!(b.next_timeout().unwrap() > Duration::ZERO);

    for _ in 0..2 {
        let batch = b.advance_tick(Sample::default).unwrap().unwrap();

        assert_eq!(batch.steps[0].inputs.clients[0].input, command);
        assert_eq!(b.confirmed_until(), b.next_tick());
    }
}
