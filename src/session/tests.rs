use super::*;
use crate::SyncTest;
use hegel::{TestCase, generators as gs};
use serde::{Deserialize, Serialize};
use std::num::{NonZeroU16, NonZeroU32};

#[derive(Serialize, Deserialize, Default, Debug, Clone, PartialEq)]
struct Byte(u8);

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

const A: ClientId = ClientId(101);
const B: ClientId = ClientId(42);

fn new() -> Session<Byte> {
    Session::new(A, A, [B], Options::default()).unwrap()
}

// Each byte describes which bits changed from the previous tick. For example,
// starting from zero, [4, 1] represents the inputs 4 and 5 because 4 XOR 1 is 5.
fn inputs(start: u32, ack: u32, delta: &[u8]) -> Vec<u8> {
    let mut packet = Header::Inputs {
        start: Tick(start),
        ack: Tick(ack),
    }
    .bytes();
    for &n in delta {
        let record = wire::encode(&[], &[n]);
        packet.push(record.len() as u8);
        packet.extend_from_slice(&record);
    }
    packet
}

#[test]
fn malformed_suffix_does_not_consume_ack_or_baseline() {
    let mut s = new();
    s.advance_tick(Byte::default).unwrap();
    assert!(!s.receive_datagram(Duration::ZERO, B, &Header::Ack(Tick(1)).bytes()));

    // B cannot have received tick zero because we have not sent it yet.
    assert_eq!(s.peers[&B].acked, Tick(0));
    s.pop_datagram().unwrap();

    let valid = inputs(0, 1, &[4, 1]);
    for suffix in [&[1, 0xff][..], &[3, 4, 67, 66], &[1, 3], &[0], &[3, 1]] {
        let mut invalid = valid.clone();
        invalid.extend_from_slice(suffix);
        assert!(!s.receive_datagram(Duration::ZERO, B, &invalid));

        assert_eq!(s.peers[&B].acked, Tick(0));
        assert_eq!(s.streams[&B].until, Tick(0));
        assert!(s.pop_datagram().is_none());
    }
    assert!(s.receive_datagram(Duration::ZERO, B, &valid));

    assert_eq!(s.peers[&B].acked, Tick(1));
    assert_eq!(s.streams[&B].actual[&Tick(1)], Byte(5));
}

#[test]
fn malformed_runs_are_rejected_before_buffering() {
    let mut s = new();
    let mut packet = inputs(1, 0, &[1, 2]);
    packet.extend_from_slice(&[1, 0xff]);
    s.receive_datagram(Duration::ZERO, B, &packet);
    assert!(!s.peers[&B].rx.has_pending(Tick(1)));
    assert!(s.pop_datagram().is_none());

    s.receive_datagram(Duration::ZERO, B, &inputs(0, 0, &[4]));
    assert_eq!(s.streams[&B].until, Tick(1));
    s.receive_datagram(Duration::ZERO, B, &inputs(1, 0, &[1, 2]));
    assert_eq!(s.streams[&B].actual[&Tick(2)], Byte(7));
}

#[test]
fn held_suffix_is_atomic_and_retryable() {
    let mut s = new();
    let good = inputs(1, 0, &[1, 2]);

    // A valid literal run expands to two bytes. Only decoding against the
    // missing predecessor reveals a trailing byte after the Byte input.
    let mut held = good.clone();
    held.extend_from_slice(&[3, 4, 67, 66]);
    s.receive_datagram(Duration::ZERO, B, &held);
    assert!(s.peers[&B].rx.has_pending(Tick(1)));
    assert!(s.pop_datagram().is_none());

    s.receive_datagram(Duration::ZERO, B, &inputs(0, 0, &[4]));
    assert!(!s.peers[&B].rx.has_pending(Tick(1)));
    assert_eq!(s.streams[&B].until, Tick(1));
    assert!(!s.streams[&B].actual.contains_key(&Tick(1)));
    s.receive_datagram(Duration::ZERO, B, &good);

    assert_eq!(s.streams[&B].actual[&Tick(2)], Byte(7));
    s.receive_datagram(Duration::ZERO, B, &inputs(0, 0, &[10, 2, 3, 1]));

    assert_eq!(s.streams[&B].actual[&Tick(3)], Byte(6));
}

#[test]
fn skipped_sample_resends_once_even_when_timer_fires() {
    let mut s = new();
    s.set_target_input_delay(1).unwrap();
    s.advance_tick(Byte::default).unwrap();
    let first = s.pop_datagram().unwrap().bytes;
    s.set_target_input_delay(0).unwrap();
    s.handle_timeout(Duration::ZERO);
    s.advance_tick(Byte::default).unwrap();

    assert_eq!(s.effective_input_delay(), 0);
    let packets = std::iter::from_fn(|| s.pop_datagram())
        .filter(|p| p.bytes == first)
        .count();

    assert_eq!(packets, 1);
}

#[test]
fn resend_the_entire_unacknowledged_window_then_resume() {
    let mut s = new();
    s.set_target_input_delay(30).unwrap();
    let mut last = vec![];

    let mut receiver = Session::<Byte>::new(B, A, [A], Options::default()).unwrap();
    receiver.set_target_input_delay(WINDOW - 1).unwrap();
    receiver.advance_tick(Byte::default).unwrap();
    s.receive_datagram(Duration::ZERO, B, &receiver.pop_datagram().unwrap().bytes);

    for n in 0..WINDOW - 30 {
        s.advance_tick(|| Byte(n as u8)).unwrap().unwrap();

        while let Some(packet) = s.pop_datagram() {
            last = packet.bytes;
        }
    }

    assert_eq!(s.output.records.len(), WINDOW as usize);
    assert!(s.advance_tick(|| unreachable!()).unwrap().is_none());
    receiver.receive_datagram(Duration::ZERO, A, &last);

    assert_eq!(receiver.streams[&A].until, Tick(WINDOW));
    assert_eq!(receiver.streams[&A].actual[&Tick(127)], Byte(97));
    s.receive_datagram(Duration::ZERO, B, &receiver.pop_datagram().unwrap().bytes);
    s.advance_tick(Byte::default).unwrap().unwrap();

    assert_eq!(s.output.records.len(), 1);
}

#[test]
fn future_stale_duplicate_and_impossible_probes() {
    let mut peer = Peer::default();
    let sent = Duration::from_secs(1);
    peer.probes.push_back((sent, Tick(100)));
    assert!(!peer.observe(sent, sent, Tick(99), Tick(102), Tick(106)));

    for (now, remote, valid) in [
        (0, 102, false),
        (20, 102, false),
        (2, u32::MAX, false),
        (2, 102, true),
        (2, 102, false),
    ] {
        assert_eq!(
            peer.observe(
                sent,
                Duration::from_secs(now),
                Tick(100),
                Tick(remote),
                Tick(106)
            ),
            valid
        );
    }

    assert_eq!(peer.stats.tick_advantage, 1.);
}

#[test]
fn incoming_flood_cannot_grow_reply_queue() {
    let mut s = new();
    let ping = Header::Ping {
        sent: Duration::ZERO,
        tick: Tick(0),
    }
    .bytes();
    for _ in 0..10_000 {
        s.receive_datagram(Duration::ZERO, B, &ping);
    }

    assert!(s.outgoing.0.len() <= 4096);
}

#[hegel::test]
fn arbitrary_datagrams_and_retry(tc: TestCase) {
    let mut s = new();
    let bytes = tc.draw(gs::vecs(gs::integers::<u8>()).max_size(512));
    s.receive_datagram(Duration::ZERO, B, &bytes);
    let until = s.streams[&B].until;

    assert!(until.0 <= WINDOW);
    if until == Tick(0) {
        s.receive_datagram(Duration::ZERO, B, &inputs(0, 0, &[7]));

        assert_eq!(s.streams[&B].actual[&Tick(0)], Byte(7));
    }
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

    let mut s = Session::new(A, A, [B], options).unwrap();
    for _ in 0..3 {
        let batch = s.advance_tick(Byte::default).unwrap().unwrap();
        if s.next_tick() == Tick(3) {
            s.receive_datagram(Duration::ZERO, B, &inputs(0, 0, &[0, 5, 0]));

            assert_eq!(s.confirmed_until(), Tick(0));
        }

        for step in batch.steps {
            assert!(step.needs_checksum);
            s.submit_checksum(step.snapshot_tick, 0);
        }
    }
    let corrected = s.advance_tick(Byte::default).unwrap().unwrap();

    assert_eq!(corrected.start, Tick(0));
    assert_eq!(corrected.steps[1].inputs.clients[0].input, Byte(5));
    assert_eq!(s.requested[&Tick(1)], Some(0));
    assert_eq!(s.requested[&Tick(2)], None);
    s.submit_checksum(Tick(1), 0);
    for t in 2..=4 {
        s.submit_checksum(Tick(t), 5);
    }
    s.advance_tick(Byte::default).unwrap().unwrap();

    assert_eq!(s.requested[&Tick(2)], Some(5));
    s.submit_checksum(Tick(2), 0);
    assert!(matches!(
        s.pop_event().unwrap(),
        Some(Event::Desync {
            tick: Tick(2),
            first: (A, 5),
            second: (A, 0)
        })
    ));
}

#[hegel::test]
fn near_valid_duplicates_cannot_ack_or_refresh(tc: TestCase) {
    let value = tc.draw(gs::integers::<u8>());

    let mut s = new();
    s.advance_tick(Byte::default).unwrap();
    s.pop_datagram().unwrap();
    s.receive_datagram(Duration::ZERO, B, &inputs(0, 0, &[value]));
    s.pop_datagram().unwrap();

    // Truncate a record after its length or partway through its data.
    // Vary how many of the earlier inputs the receiver has already accepted.
    let start = tc.draw(gs::integers::<u32>().max_value(1));
    let mut packet = inputs(start, 1, &[]);
    let len = tc.draw(gs::integers::<u8>().max_value(63));
    packet.push(len);
    if len > 0 {
        packet.push(2 * len);
        packet.extend(std::iter::repeat_n(9, len as usize - 1));
    }
    assert!(!s.receive_datagram(Duration::from_secs(1), B, &packet));

    assert_eq!(
        s.network_stats(B).unwrap().last_received,
        Some(Duration::ZERO)
    );
    assert_eq!(s.peers[&B].acked, Tick(0));
    assert!(s.pop_datagram().is_none());

    s.receive_datagram(Duration::from_secs(2), B, &inputs(0, 1, &[value, 1]));

    assert_eq!(s.streams[&B].actual[&Tick(1)], Byte(value ^ 1));
    assert_eq!(s.peers[&B].acked, Tick(1));
}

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
        max_prediction: tc.draw(gs::integers::<u32>().max_value(128)),
        sync_test: NonZeroU16::new(distance).map_or(SyncTest::Disabled, |distance| {
            SyncTest::Replay { distance, verify }
        }),
        checksum_interval: NonZeroU32::new(tc.draw(gs::integers::<u32>())),
        target_bytes: tc.draw(gs::integers::<u16>()) as usize,
        max_bytes: tc.draw(gs::integers::<u32>().max_value(65536)) as usize,
    };
    let session = Session::<Byte>::new(A, A, [], options);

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
    assert!(session.started_offline());
    session.advance_tick(Byte::default).unwrap().unwrap();

    assert_eq!(session.next_timeout(), None);
    assert!(session.pop_datagram().is_none());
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

    let result = Session::new(A, A, reversed, Options::default());
    if expected.len() != ids.len() + 3 {
        assert!(matches!(
            result,
            Err(SessionCreationError::DuplicateClient(_))
        ));
        return;
    }
    let batch = result
        .unwrap()
        .advance_tick(Byte::default)
        .unwrap()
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
fn prediction_repeats_without_chaining(tc: TestCase) {
    let seed = tc.draw(gs::integers::<u8>());
    let gap = tc.draw(gs::integers::<u32>().max_value(127));

    let mut s = Session::new(
        A,
        A,
        [B],
        Options {
            max_prediction: gap,
            ..Default::default()
        },
    )
    .unwrap();
    s.receive_datagram(Duration::ZERO, B, &inputs(0, 0, &[seed]));
    s.advance_tick(Byte::default).unwrap().unwrap();

    for _ in 0..gap {
        let batch = s.advance_tick(Byte::default).unwrap().unwrap();
        let remote = &batch.steps[0].inputs.clients[0];

        assert_eq!(s.confirmed_until(), Tick(1));
        assert_eq!(remote.input, Byte(seed.wrapping_add(1)));
    }

    assert!(s.advance_tick(Byte::default).unwrap().is_none());
}

#[hegel::test]
fn correction_only_uses_earliest_mismatch(tc: TestCase) {
    let c = ClientId(6);
    let d = ClientId(7);
    let peers = [B, c, d];
    let mut s = Session::new(A, A, peers, Options::default()).unwrap();
    for _ in 0..8 {
        s.advance_tick(Byte::default).unwrap().unwrap();
    }

    assert!(s.advance_tick(Byte::default).unwrap().is_none());

    for id in peers {
        assert!(s.network_stats(id).unwrap().waiting_for_input);
    }

    let first = tc.draw(gs::integers::<u32>().max_value(7));
    let second = tc.draw(gs::integers::<u32>().max_value(7));
    for (id, index) in [(B, first), (c, second)] {
        let mut delta = vec![0; index as usize];
        delta.push(1);
        assert!(s.receive_datagram(Duration::ZERO, id, &inputs(0, 0, &delta)));
        assert!(!s.network_stats(id).unwrap().waiting_for_input);
    }

    let batch = s.advance_tick(|| unreachable!()).unwrap().unwrap();

    assert_eq!(batch.start, Tick(first.min(second)));
    assert_eq!(batch.steps.last().unwrap().snapshot_tick, Tick(8));
    assert!(batch.steps.iter().all(|step| !step.needs_checksum));
    assert_eq!(s.next_tick(), Tick(8));
    assert!(s.network_stats(d).unwrap().waiting_for_input);
    assert_eq!(s.confirmed_until(), Tick(0));
}

#[hegel::test]
fn checksum_schedule_includes_replayed_snapshots(tc: TestCase) {
    let verify = tc.draw(gs::booleans());
    let distance = tc.draw(gs::integers::<u16>().max_value(12));
    let period = tc.draw(gs::integers::<u32>().min_value(1).max_value(9));

    let mut s = Session::new(
        A,
        A,
        [],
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
        let batch = s.advance_tick(Byte::default).unwrap().unwrap();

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
fn silence_keeps_timer_deadlines_active(tc: TestCase) {
    let start = Duration::from_secs(tc.draw(gs::integers::<u64>()));
    let mut s = new();
    assert_eq!(s.next_timeout(), Some(Duration::ZERO));

    for now in [start, start.saturating_add(Duration::from_secs(60))] {
        s.handle_timeout(now);
        let probe = Header::Ping {
            sent: now,
            tick: Tick::ZERO,
        };
        assert_eq!(s.pop_datagram().unwrap().bytes, probe.bytes());
        assert_eq!(
            s.next_timeout(),
            Some(now.saturating_add(Duration::from_millis(100)))
        );
    }

    assert_eq!(s.network_stats(B).unwrap().last_received, None);
    assert!(s.pop_event().unwrap().is_none());
    assert!(!s.started_offline());
}

#[hegel::test]
fn all_negative_leads_and_smoothing(tc: TestCase) {
    let c = ClientId(3);

    let mut s = Session::<Byte>::new(A, A, [B, c], Options::default()).unwrap();
    let x = tc.draw(gs::integers::<u32>().min_value(1).max_value(127));
    let y = tc.draw(gs::integers::<u32>().min_value(1).max_value(127));
    let rtt = tc.draw(gs::integers::<u64>().max_value(200));
    let probe = |remote, sent| {
        Header::Pong {
            tick: Tick(0),
            sent,
            remote: Tick(remote),
        }
        .bytes()
    };
    s.handle_timeout(Duration::ZERO);
    for (id, lead) in [(B, x), (c, y)] {
        s.receive_datagram(Duration::from_millis(rtt), id, &probe(lead, Duration::ZERO));
    }

    assert_eq!(s.tick_advantage(), -f64::from(x.min(y)));

    s.connection_lost(c);
    s.advance_tick(|| unreachable!()).unwrap();
    for msg in [
        Message::Receipt {
            round: 1,
            source: c,
            until: Tick(0),
        },
        Message::Frozen {
            round: 1,
            confirmed: Tick(0),
        },
    ] {
        s.receive_reliable(B, &postcard::to_allocvec(&msg).unwrap());
    }
    assert!(!s.recovering());

    assert_eq!(s.tick_advantage(), -f64::from(x));
    s.handle_timeout(PROBE);
    s.receive_datagram(PROBE + Duration::from_millis(20), B, &probe(y, PROBE));

    let stats = s.network_stats(B).unwrap();

    assert_eq!(
        stats.round_trip,
        Some(Duration::from_micros(750 * rtt + 5000))
    );
    assert_eq!(
        stats.tick_advantage,
        -f64::from(x) + 0.15 * (f64::from(x) - f64::from(y))
    );
}

#[hegel::test]
fn only_a_sent_prefix_can_be_acknowledged(tc: TestCase) {
    let c = ClientId(3);

    let mut s = Session::new(A, A, [B, c], Options::default()).unwrap();
    let delay = tc.draw(gs::integers::<u32>().max_value(127));
    s.set_target_input_delay(delay).unwrap();
    s.advance_tick(Byte::default).unwrap();
    while s.pop_datagram().is_some() {}
    let prefix = tc.draw(gs::integers::<u32>().max_value(129));
    let sent = delay + 1;
    let accepted = s.receive_datagram(Duration::ZERO, B, &Header::Ack(Tick(prefix)).bytes());
    assert_eq!(accepted, prefix <= sent);

    let expected = sent.checked_sub(prefix).unwrap_or(sent);

    assert_eq!(s.network_stats(B).unwrap().unacked_inputs, expected);
    assert_eq!(s.network_stats(c).unwrap().unacked_inputs, sent);
    assert_eq!(s.set_target_input_delay(128), Err(InvalidInputDelay(128)));
    assert_eq!(s.target_input_delay(), delay);
}

#[test]
fn rejected_inputs_do_not_clear_a_lockstep_wait() {
    let mut s = Session::<Byte>::new(
        A,
        A,
        [B],
        Options {
            max_prediction: 0,
            target_bytes: 64,
            max_bytes: 64,
            ..Options::default()
        },
    )
    .unwrap();

    let now = Duration::from_secs(1);
    assert!(!s.receive_datagram(now, B, &inputs(0, 0, &[1; 64])));
    assert!(!s.receive_datagram(now, B, &inputs(1, 0, &[1])));
    let stats = s.network_stats(B).unwrap();
    assert_eq!(stats.last_received, None);
    assert!(stats.waiting_for_input);

    s.connection_lost(B);
    assert!(!s.receive_datagram(now, B, &inputs(0, 0, &[1])));
    assert_eq!(s.network_stats(B).unwrap().last_received, None);
}

#[test]
fn an_old_receipt_counts_as_contact_without_moving_the_cursor() {
    let mut s = new();
    s.advance_tick(Byte::default).unwrap();
    s.pop_datagram().unwrap();
    assert!(s.receive_datagram(Duration::ZERO, B, &Header::Ack(Tick(1)).bytes()));

    let now = Duration::from_secs(1);
    assert!(s.receive_datagram(now, B, &Header::Ack(Tick::ZERO).bytes()));
    assert_eq!(s.network_stats(B).unwrap().last_received, Some(now));
    assert_eq!(s.network_stats(B).unwrap().unacked_inputs, 0);
}

#[hegel::test]
fn authoritative_padding_survives_the_wire(tc: TestCase) {
    let initial = tc.draw(gs::integers::<u32>().max_value(126));
    let target = tc.draw(gs::integers::<u32>().min_value(initial + 1).max_value(127));
    let held = Byte(tc.draw(gs::integers::<u8>().min_value(1)));

    // Byte::pad repeats a held value. Its predictor increments it, so even a
    // single prediction in place of padding changes the observed input.
    let mut a = new();
    let mut b = Session::<Byte>::new(
        B,
        A,
        [A],
        Options {
            max_prediction: 0,
            ..Default::default()
        },
    )
    .unwrap();
    a.set_target_input_delay(initial).unwrap();
    a.advance_tick(|| held.clone()).unwrap();
    while let Some(packet) = a.pop_datagram() {
        b.receive_datagram(Duration::ZERO, A, &packet.bytes);
    }
    while let Some(packet) = b.pop_datagram() {
        a.receive_datagram(Duration::ZERO, B, &packet.bytes);
    }

    // The receiver can look ahead only 128 ticks. It must run tick zero
    // before it can accept the next sample at tick 128.
    let first = b.advance_tick(Byte::default).unwrap().unwrap();
    let expected = if initial == 0 {
        held.clone()
    } else {
        Byte::default()
    };
    assert_eq!(first.steps[0].inputs.clients[1].input, expected);

    a.set_target_input_delay(target).unwrap();
    a.advance_tick(Byte::default).unwrap().unwrap();
    while let Some(packet) = a.pop_datagram() {
        b.receive_datagram(Duration::ZERO, A, &packet.bytes);
    }

    for tick in 1..=target + 1 {
        let expected = if (initial..=target).contains(&tick) {
            held.clone()
        } else {
            Byte::default()
        };
        assert_eq!(a.local_input(Tick(tick)), Some(&expected));

        // Send receipts back to the other machine so it can keep sampling.
        while let Some(packet) = b.pop_datagram() {
            a.receive_datagram(Duration::ZERO, B, &packet.bytes);
        }
        while let Some(packet) = a.pop_datagram() {
            b.receive_datagram(Duration::ZERO, A, &packet.bytes);
        }
        let batch = b.advance_tick(Byte::default).unwrap().unwrap();
        assert_eq!(batch.steps[0].inputs.clients[1].input, expected);
        assert_eq!(b.confirmed_until(), Tick(tick + 1));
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
    session.output.until = session.next;
    session.peers.get_mut(&B).unwrap().acked = session.next;
    assert_eq!(
        session.advance_tick(Byte::default).unwrap_err(),
        AdvanceError::SessionFailed(SessionFailure::TickExhausted)
    );
    assert_eq!(
        session
            .advance_tick(|| panic!("a failed session asked for another sample"))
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
    let mut session = Session::new(A, A, [B], Options::default()).unwrap();
    let failure = session.advance_tick(|| Unencodable).unwrap_err();
    assert_eq!(
        failure,
        AdvanceError::SessionFailed(SessionFailure::InputSerializationFailed)
    );
    assert_eq!(
        session
            .advance_tick(|| panic!("a failed session asked for another sample"))
            .unwrap_err(),
        failure
    );
    assert!(session.pop_datagram().is_none());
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

#[test]
fn event_overflow_is_not_a_stall() {
    let mut session = new();
    for _ in 0..4096 {
        session.events.push_back(Event::Disconnected(B));
    }

    session.requested.insert(Tick(1), Some(7));
    session.submit_checksum(Tick(1), 8);
    assert!(!session.checksums.contains_key(&Tick(1)));

    assert_eq!(
        session.pop_event().unwrap_err(),
        SessionFailure::EventOverflow
    );
    assert_eq!(
        session
            .advance_tick(|| panic!("the session collected input after its event queue overflowed"))
            .unwrap_err(),
        AdvanceError::SessionFailed(SessionFailure::EventOverflow)
    );
}

#[hegel::test]
fn buffered_input_iteration_starts_at_the_requested_tick(tc: TestCase) {
    let delay = tc.draw(gs::integers::<u32>().max_value(127));
    let since = tc.draw(gs::integers::<u32>().max_value(150));
    let mut session = Session::new(
        A,
        A,
        [],
        Options {
            max_prediction: 0,
            ..Default::default()
        },
    )
    .unwrap();
    session.set_target_input_delay(delay).unwrap();
    for value in 1..=12 {
        session.advance_tick(|| Byte(value)).unwrap().unwrap();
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

#[hegel::test]
fn the_first_failure_preempts_events_and_late_work(tc: TestCase) {
    let bad_replay_first = tc.draw(gs::booleans());
    let c = ClientId(13);
    let mut session = Session::new(
        A,
        A,
        [B, c],
        Options {
            sync_test: SyncTest::Replay {
                distance: NonZeroU16::MIN,
                verify: true,
            },
            ..Default::default()
        },
    )
    .unwrap();
    for id in [B, c] {
        session.receive_datagram(Duration::ZERO, id, &inputs(0, 0, &[1, 1]));
    }
    session.advance_tick(Byte::default).unwrap().unwrap();
    session.submit_checksum(Tick(1), 31);
    let batch = session.advance_tick(Byte::default).unwrap().unwrap();
    assert_eq!(batch.steps[0].snapshot_tick, Tick(1));
    assert_eq!(session.confirmed_until(), Tick(1));

    // The worker is recomputing snapshot one. A disagreement between the
    // two guests and queued probes must not hide the first fatal error.
    session.observe_checksum(B, Tick(1), 31);
    session.observe_checksum(c, Tick(1), 32);
    session.handle_timeout(Duration::from_secs(3));
    assert!(!session.events.queue.is_empty());
    assert!(!session.outgoing.0.is_empty());
    if bad_replay_first {
        session.submit_checksum(Tick(1), 32);
    }
    let cause = SessionFailure::InvalidControl(B);

    session.receive_reliable(B, &[]);
    session.receive_reliable(c, &[]);
    assert_eq!(session.pop_event().unwrap_err(), cause);
    let requests = session.requested.clone();
    let checksums = session.checksums.clone();
    for step in batch.steps {
        session.submit_checksum(step.snapshot_tick, 32);
    }
    session.submit_checksum(Tick::ZERO, 0);
    assert_eq!(session.requested, requests);
    assert_eq!(session.checksums, checksums);

    session.handle_timeout(Duration::MAX);
    assert_eq!(session.pop_event().unwrap_err(), cause);
    assert!(session.pop_datagram().is_none());
    assert!(session.next_timeout().is_none());
    assert_eq!(
        session
            .advance_tick(|| panic!("a failed session asked for another sample"))
            .unwrap_err(),
        AdvanceError::SessionFailed(cause)
    );
}

#[hegel::test]
fn unknown_authority_cannot_start_a_session(tc: TestCase) {
    let id = ClientId(tc.draw(gs::integers::<u64>()));
    let result = Session::<Byte>::new(A, id, [B], Options::default());
    if id == A || id == B {
        assert!(result.is_ok());
    } else {
        assert_eq!(
            result.err(),
            Some(SessionCreationError::UnknownAuthority(id))
        );
    }
}

#[hegel::test]
fn repeated_fetch_stops_without_queuing_another_copy(tc: TestCase) {
    let c = ClientId(5);
    let mut guest = Session::<Byte>::new(B, A, [A, c], Options::default()).unwrap();
    let count = tc.draw(gs::integers::<u32>().min_value(1).max_value(WINDOW));
    guest.receive_datagram(Duration::ZERO, c, &inputs(0, 0, &vec![1; count as usize]));
    let prepare = postcard::to_allocvec(&Message::Prepare {
        round: 1,
        lost: c,
        scheduled: None,
    })
    .unwrap();
    guest.receive_reliable(A, &prepare);
    guest.advance_tick(|| unreachable!()).unwrap();
    while guest.pop_reliable(A).is_some() {}

    let fetch = postcard::to_allocvec(&Message::Fetch {
        round: 1,
        source: c,
        start: Tick::ZERO,
        end: Tick(count),
    })
    .unwrap();
    guest.receive_reliable(A, &fetch);
    assert!(guest.pop_event().unwrap().is_none());
    guest.receive_reliable(A, &fetch);
    assert_eq!(
        guest.pop_event().unwrap_err(),
        SessionFailure::InvalidControl(A)
    );
    assert!(guest.pop_reliable(A).is_none());
}

#[hegel::test]
fn malformed_control_cannot_commit_partial_data(tc: TestCase) {
    let c = ClientId(5);
    let mut guest = Session::<Byte>::new(B, A, [A, c], Options::default()).unwrap();
    guest.receive_reliable(
        A,
        &postcard::to_allocvec(&Message::Prepare {
            round: 1,
            lost: c,
            scheduled: None,
        })
        .unwrap(),
    );
    guest.advance_tick(|| unreachable!()).unwrap();
    let mut data = postcard::to_allocvec(&Message::Data {
        round: 1,
        source: c,
        tick: Tick(0),
    })
    .unwrap();
    let bytes = inputs(0, 0, &[4]);
    let (_, record) = postcard::take_from_bytes::<Header>(&bytes).unwrap();
    data.extend_from_slice(record);
    data.extend(tc.draw(gs::vecs(gs::integers::<u8>()).min_size(1).max_size(128)));
    guest.receive_reliable(A, &data);
    assert_eq!(
        guest.pop_event().unwrap_err(),
        SessionFailure::InvalidControl(A)
    );
    assert_eq!(guest.streams[&c].until, Tick::ZERO);
    assert_eq!(guest.streams[&c].left, None);
}

#[test]
fn recovery_keeps_exactly_the_last_window_of_deltas() {
    let mut session = new();
    for n in 0..4 * WINDOW {
        session.receive_datagram(Duration::ZERO, B, &inputs(n, n, &[1]));
        session.advance_tick(Byte::default).unwrap().unwrap();
        while session.pop_datagram().is_some() {}
        let retained = &session.peers[&B].rx.recent;
        assert_eq!(retained.len(), (n + 1).min(WINDOW) as usize);
        assert_eq!(
            retained.first_key_value().unwrap().0,
            &Tick((n + 1).saturating_sub(WINDOW))
        );
    }
    assert_eq!(session.confirmed_until(), Tick(4 * WINDOW));
}

#[test]
fn invalid_reports_identify_the_sender_regardless_of_worker_order() {
    let lost = ClientId(5);
    for ready in [false, true] {
        for (local, until, confirmed) in [(0, WINDOW + 1, 0), (1, 0, 1)] {
            let mut host = Session::new(A, A, [B, lost], Options::default()).unwrap();
            if local == 1 {
                host.receive_datagram(Duration::ZERO, lost, &inputs(0, 0, &[1]));
            }
            host.advance_tick(Byte::default).unwrap();
            host.connection_lost(lost);
            if ready {
                host.advance_tick(|| unreachable!()).unwrap();
            }

            let receipt = Message::Receipt {
                round: 1,
                source: lost,
                until: Tick(until),
            };
            host.receive_reliable(B, &postcard::to_allocvec(&receipt).unwrap());
            let frozen = Message::Frozen {
                round: 1,
                confirmed: Tick(confirmed),
            };
            host.receive_reliable(B, &postcard::to_allocvec(&frozen).unwrap());
            assert_eq!(
                host.pop_event().unwrap_err(),
                SessionFailure::InvalidControl(B)
            );
        }
    }
}

#[test]
fn incompatible_guest_reports_do_not_implicate_the_last_worker_or_reporter() {
    let lost = ClientId(5);
    let other = ClientId(6);
    for ready in [false, true] {
        for order in [[B, other], [other, B]] {
            let mut host = Session::new(A, A, [B, other, lost], Options::default()).unwrap();
            host.receive_datagram(Duration::ZERO, lost, &inputs(0, 0, &[1]));
            host.advance_tick(Byte::default).unwrap();
            host.connection_lost(lost);
            if ready {
                host.advance_tick(|| unreachable!()).unwrap();
            }

            // The host has one input, so either guest could be right in isolation.
            for id in order {
                let until = if id == B {
                    Tick::ZERO
                } else {
                    Tick(WINDOW + 1)
                };
                let receipt = Message::Receipt {
                    round: 1,
                    source: lost,
                    until,
                };
                host.receive_reliable(id, &postcard::to_allocvec(&receipt).unwrap());
                let frozen = Message::Frozen {
                    round: 1,
                    confirmed: Tick::ZERO,
                };
                host.receive_reliable(id, &postcard::to_allocvec(&frozen).unwrap());
            }
            if !ready {
                assert!(host.pop_event().unwrap().is_none());
                assert!(host.advance_tick(|| unreachable!()).is_err());
            }
            assert_eq!(
                host.pop_event().unwrap_err(),
                SessionFailure::InconsistentRecovery
            );
        }
    }
}

#[test]
fn a_second_loss_can_invalidate_an_earlier_departed_guests_checksums() {
    let c = ClientId(5);
    let d = ClientId(6);
    let mut host = Session::new(
        A,
        A,
        [B, c, d],
        Options {
            checksum_interval: NonZeroU32::new(1),
            ..Options::default()
        },
    )
    .unwrap();
    for id in [B, c, d] {
        host.receive_datagram(
            Duration::ZERO,
            id,
            &inputs(0, 0, if id == c { &[1] } else { &[1, 1, 1] }),
        );
    }
    for n in 1..=4 {
        host.advance_tick(Byte::default).unwrap().unwrap();
        host.submit_checksum(Tick(n), 10);
        host.observe_checksum(d, Tick(n), 10);
    }
    assert_eq!(host.confirmed_until(), Tick(1));
    let report = |host: &mut Session<Byte>, id, round, source, until, confirmed| {
        for msg in [
            Message::Receipt {
                round,
                source,
                until: Tick(until),
            },
            Message::Frozen {
                round,
                confirmed: Tick(confirmed),
            },
        ] {
            host.receive_reliable(id, &postcard::to_allocvec(&msg).unwrap());
        }
    };

    // C confirmed through snapshot 3. Its new snapshot 4 must not be
    // compared with D's old one. Snapshot 3 is still comparable.
    host.connection_lost(d);
    host.advance_tick(|| unreachable!()).unwrap();
    report(&mut host, B, 1, d, 3, 1);
    report(&mut host, c, 1, d, 3, 3);
    assert!(matches!(host.pop_event().unwrap(), Some(Event::Disconnected(id)) if id == d));
    host.observe_checksum(c, Tick(3), 11);
    assert!(
        matches!(host.pop_event().unwrap(), Some(Event::Desync { tick: Tick(3), first: (id, 10), second: (other, 11) }) if id == d && other == c)
    );
    host.observe_checksum(c, Tick(4), 12);
    assert!(host.pop_event().unwrap().is_none());

    // Losing C now moves the next decision back to 1. Neither C nor D's
    // later results apply. Still compare the two survivors with each other.
    host.connection_lost(c);
    host.advance_tick(|| unreachable!()).unwrap();
    report(&mut host, B, 2, c, 1, 1);
    assert!(matches!(host.pop_event().unwrap(), Some(Event::Disconnected(id)) if id == c));
    for n in 2..=4 {
        host.observe_checksum(B, Tick(n), 20);
    }
    assert!(host.pop_event().unwrap().is_none());
    host.observe_checksum(A, Tick(2), 21);
    assert!(matches!(
        host.pop_event().unwrap(),
        Some(Event::Desync {
            tick: Tick(2),
            first: (B, 20),
            second: (A, 21)
        })
    ));
    assert!(host.pop_event().unwrap().is_none());
}

#[test]
fn checksum_backlogs_count_reports_not_ticks_and_membership_goes_first() {
    let options = Options {
        checksum_interval: NonZeroU32::new(1000),
        ..Options::default()
    };
    let c = ClientId(9);
    let mut host = Session::<Byte>::new(A, A, [B, c], options).unwrap();
    let mut guest = Session::<Byte>::new(B, A, [A, c], options).unwrap();
    for n in 1..=WINDOW + 2 {
        let tick = Tick(n * 1000);
        guest.observe_checksum(B, tick, n.into());
        host.observe_checksum(c, tick, n.into());
    }
    guest.leave();
    let request = guest.pop_reliable(A).unwrap();
    assert!(matches!(
        postcard::from_bytes::<Message>(&request).unwrap(),
        Message::Leave
    ));
    for n in 3..=WINDOW + 2 {
        let bytes = guest.pop_reliable(A).unwrap();
        let Message::Checksum { tick, value } = postcard::from_bytes(&bytes).unwrap() else {
            unreachable!()
        };
        assert_eq!((tick, value), (Tick(n * 1000), u128::from(n)));
    }
    assert!(guest.pop_reliable(A).is_none());

    // Compare two guests before the authority supplies its own result. The
    // second report was evicted, but the third is still available.
    host.peers.get_mut(&B).unwrap().sent_until = Tick(3000);
    for n in [2, 3] {
        let msg = Message::Checksum {
            tick: Tick(n * 1000),
            value: 0,
        };
        host.receive_reliable(B, &postcard::to_allocvec(&msg).unwrap());
    }
    assert!(
        matches!(host.pop_event().unwrap(), Some(Event::Desync { tick: Tick(3000), first: (id, 3), second: (B, 0) }) if id == c)
    );
    assert!(host.pop_event().unwrap().is_none());

    // A report cannot cover authority inputs that never went to this guest.
    let future = Message::Checksum {
        tick: Tick(4000),
        value: 0,
    };
    host.receive_reliable(B, &postcard::to_allocvec(&future).unwrap());
    assert_eq!(
        host.pop_event().unwrap_err(),
        SessionFailure::InvalidControl(B)
    );
}

#[test]
fn a_stalled_retry_cannot_change_an_assigned_authority_record() {
    let c = ClientId(9);
    let mut host = Session::new(
        A,
        A,
        [B, c],
        Options {
            max_prediction: 0,
            ..Default::default()
        },
    )
    .unwrap();
    host.set_target_input_delay(4).unwrap();
    assert!(host.advance_tick(|| Byte(7)).unwrap().is_none());
    let mut bytes = Vec::new();
    while let Some(packet) = host.pop_datagram() {
        if packet.destination == B {
            bytes.push(packet.bytes);
        }
    }
    host.kick(c).unwrap();
    assert!(host.advance_tick(|| unreachable!()).unwrap().is_none());
    assert_eq!(host.streams[&c].left, None);
    host.handle_timeout(Duration::ZERO);
    let mut retries = Vec::new();
    while let Some(packet) = host.pop_datagram() {
        if packet.destination == B
            && matches!(
                postcard::take_from_bytes::<Header>(&packet.bytes)
                    .unwrap()
                    .0,
                Header::Inputs { .. }
            )
        {
            retries.push(packet.bytes);
        }
    }
    assert_eq!(bytes, retries);
    for id in [B, c] {
        host.receive_datagram(Duration::ZERO, id, &inputs(0, 0, &[1]));
    }
    host.advance_tick(|| unreachable!()).unwrap().unwrap();
    // A skippable sample can reduce delay without assigning a new input.
    host.set_target_input_delay(3).unwrap();
    host.advance_tick(|| Byte(7)).unwrap();
    assert_eq!(host.streams[&c].left, None);
    for id in [B, c] {
        host.receive_datagram(Duration::ZERO, id, &inputs(1, 0, &[1]));
    }
    host.advance_tick(|| unreachable!()).unwrap().unwrap();
    host.advance_tick(|| Byte(8)).unwrap();
    assert_eq!(host.streams[&c].left, Some(Tick(7)));
}

#[test]
fn a_decision_is_atomic_and_only_the_authority_can_issue_it() {
    let c = ClientId(9);
    let mut guest = Session::<Byte>::new(B, A, [A, c], Options::default()).unwrap();
    let mut decision = Header::Decision {
        start: Tick::ZERO,
        ack: Tick::ZERO,
        client: c,
        reason: Departure::Left,
    }
    .bytes();
    let data = inputs(0, 0, &[1]);
    decision.extend_from_slice(postcard::take_from_bytes::<Header>(&data).unwrap().1);

    assert!(!guest.receive_datagram(Duration::ZERO, c, &decision));
    assert_eq!(guest.network_stats(c).unwrap().last_received, None);
    decision.push(1);
    assert!(!guest.receive_datagram(Duration::ZERO, A, &decision));
    assert_eq!(guest.network_stats(A).unwrap().last_received, None);
    assert!(guest.pop_datagram().is_none());
    assert_eq!(guest.streams[&c].left, None);
    assert_eq!(guest.streams[&A].until, Tick::ZERO);

    decision.pop();
    let now = Duration::from_millis(8);
    assert!(guest.receive_datagram(now, A, &decision));
    assert_eq!(guest.network_stats(A).unwrap().last_received, Some(now));
    assert_eq!(guest.streams[&c].left, Some(Tick(2)));

    let prepare = Message::Prepare {
        round: 1,
        lost: c,
        scheduled: None,
    };
    guest.receive_reliable(A, &postcard::to_allocvec(&prepare).unwrap());
    assert_eq!(
        guest.pop_event().unwrap_err(),
        SessionFailure::InvalidControl(A)
    );
}
