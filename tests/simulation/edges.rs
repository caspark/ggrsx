use super::{scenario::Scenario, simulate};
use ggrsx::{AdvanceError, ClientId, Input, Options, Session, SessionFailure, Tick};
use serde::{Deserialize, Serialize};
use std::time::Duration;

#[test]
fn a_full_resend_window_recovers_in_mixed_lockstep() {
    let mut scenario = Scenario::seeded(12, 2);
    scenario.players[0].delay = 127;
    scenario.players[0].prediction = 127;
    scenario.players[1].delay = 0;
    scenario.players[1].prediction = 0;
    scenario.start_ms = 0;
    scenario.limit = 64;

    let coverage = simulate(&scenario);
    assert_eq!(coverage.backlog, 128);
    assert!(coverage.blocked > 0 && coverage.retries > 0 && coverage.split_packets > 0);
}

#[test]
fn the_sender_stalls_until_receipts_can_get_back() {
    let mut scenario = Scenario::seeded(7, 2);
    scenario.start_ms = 0;
    scenario.heal_ms = 4200;
    scenario.loss_percent = 0;
    scenario.jitter_ms = 0;
    for player in &mut scenario.players {
        player.delay = 0;
        player.prediction = 127;
        player.worker_ms = 0;
        player.period_ms = 14;
    }

    // B has sent enough future inputs that A runs out of resend space
    // before it reaches its prediction limit. B cannot reply for 2,100 ms,
    // long enough for A to fill all 128 slots and try again.
    scenario.players[0].delay = 8;
    scenario.players[1].delay = 16;
    let result = simulate(&scenario);
    assert!(result.stalled_then_acked, "{result:?}");
}

#[test]
fn a_partition_forces_the_longest_possible_correction() {
    let mut scenario = Scenario::seeded(7, 2);
    scenario.start_ms = 0;
    scenario.heal_ms = 2900;
    scenario.loss_percent = 100;
    scenario.interval = 1;
    for player in &mut scenario.players {
        player.delay = 0;
        player.prediction = 127;
        player.worker_ms = 0;
    }

    // Neither machine has heard from the other when it reaches the last
    // prediction slot. Healing must restore snapshot zero and replace all 127
    // guesses. The session should warn of an interruption but not disconnect.
    let result = simulate(&scenario);
    assert_eq!(result.prediction, 127);
    assert_eq!(result.rollback, 127);
    assert_eq!(result.backlog, 128);
    assert_eq!(result.resumed, 2);
}

#[derive(Default, Clone, Debug, PartialEq, Serialize, Deserialize)]
struct Payload(Vec<u8>);

impl Input for Payload {
    fn predict(&self) -> Self {
        Self::default()
    }

    fn pad(&self) -> Self {
        Self::default()
    }

    fn can_skip(&self, _: &Self) -> bool {
        false
    }
}

#[test]
fn the_largest_single_input_survives_loss_and_retry() {
    let options = Options {
        target_bytes: 64,
        max_bytes: 65_535,
        ..Options::default()
    };
    let a = ClientId(1);
    let b = ClientId(2);
    let mut sender = Session::new(a, a, [b], options).unwrap();
    let mut receiver = Session::new(b, a, [a], options).unwrap();

    // For this pattern the vector length contains a single 0xff. It splits
    // the literals into two runs, so their tags need four bytes in total.
    // The vector and record lengths take three bytes each, and the sender
    // reserves 26 bytes for the reliable recovery message.
    let sample = Payload(vec![0x55; 65_535 - 36]);
    sender.advance_tick(|| sample.clone()).unwrap();
    let lost = sender.pop_datagram().unwrap();

    // An ordinary input header takes only three bytes here.
    assert_eq!(lost.bytes.len(), options.max_bytes - 26 + 3);
    assert!(sender.pop_datagram().is_none());

    sender.handle_timeout(Duration::ZERO);
    while let Some(packet) = sender.pop_datagram() {
        receiver.receive_datagram(Duration::ZERO, a, &packet.bytes);
    }

    let batch = receiver.advance_tick(Payload::default).unwrap().unwrap();
    assert_eq!(batch.steps[0].inputs.clients[0].input, sample);
    while let Some(packet) = receiver.pop_datagram() {
        sender.receive_datagram(Duration::from_millis(1), b, &packet.bytes);
    }
    assert_eq!(sender.network_stats(b).unwrap().unacked_inputs, 0);

    let mut too_large = Session::new(a, a, [b], options).unwrap();
    let mut over = sample;
    over.0.push(0x55);
    assert_eq!(
        too_large.advance_tick(|| over).unwrap_err(),
        AdvanceError::SessionFailed(SessionFailure::InputTooLarge)
    );
    assert_eq!(too_large.local_input(Tick::ZERO), None);
    assert!(too_large.pop_datagram().is_none());
}

#[test]
fn early_checksum_waits_for_the_corrected_snapshot() {
    use super::model::Controls;
    use ggrsx::Event;
    use std::num::NonZeroU32;

    for corrected in [22, 33] {
        let options = Options {
            max_prediction: 1,
            checksum_interval: NonZeroU32::new(1),
            ..Options::default()
        };
        let a = ClientId(1);
        let b = ClientId(2);
        let mut local = Session::new(a, a, [b], options).unwrap();
        let mut peer = Session::new(b, a, [a], options).unwrap();

        // A guessed B's first input and computed checksum 11. B has both
        // real inputs and computed 22. Let B's checksum overtake its input.
        local.advance_tick(Controls::default).unwrap().unwrap();
        local.submit_checksum(Tick(1), 11);
        peer.receive_datagram(Duration::ZERO, a, &local.pop_datagram().unwrap().bytes);
        peer.advance_tick(|| Controls {
            number: 1,
            ..Controls::default()
        })
        .unwrap()
        .unwrap();
        peer.submit_checksum(Tick(1), 22);
        peer.advance_tick(Controls::default).unwrap().unwrap();

        let inputs =
            std::iter::from_fn(|| peer.pop_datagram().map(|p| p.bytes)).collect::<Vec<_>>();
        local.receive_reliable(b, &peer.pop_reliable(a).unwrap());
        assert!(peer.pop_reliable(a).is_none());
        assert!(local.advance_tick(Controls::default).unwrap().is_none());
        assert_eq!(local.confirmed_until(), Tick::ZERO);
        assert!(local.pop_event().unwrap().is_none());

        for bytes in inputs {
            local.receive_datagram(Duration::from_millis(1), b, &bytes);
        }

        let correction = local.advance_tick(Controls::default).unwrap().unwrap();
        assert_eq!(correction.start, Tick::ZERO);
        assert!(local.confirmed_until() >= Tick(1));
        assert!(local.pop_event().unwrap().is_none());

        for step in correction.steps {
            local.submit_checksum(step.snapshot_tick, corrected);
        }
        local.advance_tick(Controls::default).unwrap();
        if corrected != 22 {
            let Some(Event::Desync {
                tick,
                first,
                second,
            }) = local.pop_event().unwrap()
            else {
                panic!("expected a mismatch after the corrected checksum was submitted");
            };
            assert_eq!((tick, first, second), (Tick(1), (b, 22), (a, 33)));
        }
        assert!(local.pop_event().unwrap().is_none());
    }
}

#[test]
fn an_unwritable_control_connection_does_not_slow_confirmation() {
    // Run the same 120 ms round trip twice. Keep the application from taking
    // reliable messages for longer than the session can retain every checksum.
    let live = play_with_backpressure(false);
    let stalled = play_with_backpressure(true);
    assert_eq!(live, stalled);
    assert!(live.last().unwrap().0 > Tick(400));
}

fn play_with_backpressure(stalled: bool) -> Vec<(Tick, Tick)> {
    use super::model::Controls;
    use std::{collections::VecDeque, num::NonZeroU32};
    let ids = [ClientId(8), ClientId(4)];
    let mut sessions = [0, 1].map(|i| {
        Session::new(
            ids[i],
            ids[0],
            [ids[1 - i]],
            Options {
                checksum_interval: Some(NonZeroU32::MIN),
                ..Default::default()
            },
        )
        .unwrap()
    });
    let mut packets = VecDeque::new();
    let mut progress = Vec::new();
    let mut resumed = false;
    for frame in 0..550u32 {
        let now = Duration::from_millis(u64::from(frame) * 15);
        while packets.front().is_some_and(|(due, _, _, _)| *due <= frame) {
            let (_, i, reliable, bytes): (u32, usize, bool, Vec<u8>) = packets.pop_front().unwrap();
            if reliable {
                sessions[1 - i].receive_reliable(ids[i], &bytes);
            } else {
                sessions[1 - i].receive_datagram(now, ids[i], &bytes);
            }
        }
        for (i, session) in sessions.iter_mut().enumerate() {
            session.handle_timeout(now);
            if frame == 120 || frame == 360 {
                session
                    .set_target_input_delay(if frame == 120 { 12 } else { 0 })
                    .unwrap();
            }
            if let Some(batch) = session.advance_tick(Controls::default).unwrap() {
                for step in batch.steps {
                    // One intentional error after healing must still reach the
                    // authority. Earlier matching checksums must not trigger it.
                    let mismatch = step.snapshot_tick == Tick(500) && i == 1;
                    session.submit_checksum(step.snapshot_tick, u128::from(mismatch));
                }
            }
            while let Some(packet) = session.pop_datagram() {
                packets.push_back((frame + 4, i, false, packet.bytes));
            }
            if !stalled || frame >= 420 {
                while let Some(bytes) = session.pop_reliable(ids[1 - i]) {
                    packets.push_back((frame + 4, i, true, bytes));
                }
            }
            while let Some(event) = session.pop_event().unwrap() {
                let ggrsx::Event::Desync {
                    tick,
                    first,
                    second,
                } = event
                else {
                    panic!("unexpected notice {event:?}");
                };
                assert!(!resumed);
                assert_eq!(tick, Tick(500));
                assert_eq!(first.1 + second.1, 1);
                assert_ne!(first.0, second.0);
                resumed = true;
            }
        }
        progress.push((sessions[0].confirmed_until(), sessions[1].confirmed_until()));
    }
    assert!(resumed);
    progress
}
