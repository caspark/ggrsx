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
    Session::new(A, [B], Options::default()).unwrap()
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
    s.receive(Duration::ZERO, B, &Header::Ack(Tick(1)).bytes());

    // B cannot have received tick zero because we have not sent it yet.
    assert_eq!(s.peers[&B].acked, Tick(0));
    s.pop_outgoing().unwrap();

    let valid = inputs(0, 1, &[4, 1]);
    for suffix in [&[1, 0xff][..], &[3, 4, 67, 66], &[1, 3], &[0], &[3, 1]] {
        let mut invalid = valid.clone();
        invalid.extend_from_slice(suffix);
        s.receive(Duration::ZERO, B, &invalid);

        assert_eq!(s.peers[&B].acked, Tick(0));
        assert_eq!(s.streams[&B].until, Tick(0));
        assert!(s.pop_outgoing().is_none());
    }
    s.receive(Duration::ZERO, B, &valid);

    assert_eq!(s.peers[&B].acked, Tick(1));
    assert_eq!(s.streams[&B].actual[&Tick(1)], Byte(5));
}

#[test]
fn held_suffix_is_atomic_and_retryable() {
    let mut s = new();
    let good = inputs(1, 0, &[1, 2]);

    let mut held = good.clone();
    held.extend_from_slice(&[1, 0xff]);
    s.receive(Duration::ZERO, B, &held);

    assert!(s.pop_outgoing().is_none());
    s.receive(Duration::ZERO, B, &inputs(0, 0, &[4]));

    assert_eq!(s.streams[&B].until, Tick(1));
    s.receive(Duration::ZERO, B, &good);

    assert_eq!(s.streams[&B].actual[&Tick(2)], Byte(7));
    s.receive(Duration::ZERO, B, &inputs(0, 0, &[10, 2, 3, 1]));

    assert_eq!(s.streams[&B].actual[&Tick(3)], Byte(6));
}

#[test]
fn skipped_sample_resends_once_even_when_timer_fires() {
    let mut s = new();
    s.set_target_input_delay(1).unwrap();
    s.advance_tick(Byte::default).unwrap();
    let first = s.pop_outgoing().unwrap().bytes;
    s.set_target_input_delay(0).unwrap();
    s.handle_timeout(Duration::ZERO);
    s.advance_tick(Byte::default).unwrap();

    assert_eq!(s.effective_input_delay(), 0);
    let packets = std::iter::from_fn(|| s.pop_outgoing())
        .filter(|p| p.bytes == first)
        .count();

    assert_eq!(packets, 1);
}

#[test]
fn resend_the_entire_unacknowledged_window_then_resume() {
    let mut s = new();
    s.set_target_input_delay(30).unwrap();
    let mut last = vec![];

    let mut receiver = Session::<Byte>::new(B, [A], Options::default()).unwrap();
    receiver.set_target_input_delay(WINDOW - 1).unwrap();
    receiver.advance_tick(Byte::default).unwrap();
    s.receive(Duration::ZERO, B, &receiver.pop_outgoing().unwrap().bytes);

    for n in 0..WINDOW - 30 {
        s.advance_tick(|| Byte(n as u8)).unwrap().unwrap();

        while let Some(packet) = s.pop_outgoing() {
            last = packet.bytes;
        }
    }

    assert_eq!(s.output.records.len(), WINDOW as usize);
    assert!(s.advance_tick(|| unreachable!()).unwrap().is_none());
    receiver.receive(Duration::ZERO, A, &last);

    assert_eq!(receiver.streams[&A].until, Tick(WINDOW));
    assert_eq!(receiver.streams[&A].actual[&Tick(127)], Byte(97));
    s.receive(Duration::ZERO, B, &receiver.pop_outgoing().unwrap().bytes);
    s.advance_tick(Byte::default).unwrap().unwrap();

    assert_eq!(s.output.records.len(), 1);
}

#[test]
fn future_stale_duplicate_and_impossible_probes() {
    let mut peer = Peer::default();
    let sent = Duration::from_secs(1);
    peer.probes.push_back((sent, Tick(100)));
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
                Tick(106),
                Duration::from_secs(5)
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
        s.receive(Duration::ZERO, B, &ping);
    }

    assert!(s.outgoing.0.len() <= 4096);
}

#[hegel::test]
fn arbitrary_datagrams_and_retry(tc: TestCase) {
    let mut s = new();
    let bytes = tc.draw(gs::vecs(gs::integers::<u8>()).max_size(512));
    s.receive(Duration::ZERO, B, &bytes);
    let until = s.streams[&B].until;

    assert!(until.0 <= WINDOW);
    if until == Tick(0) {
        s.receive(Duration::ZERO, B, &inputs(0, 0, &[7]));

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

    let mut s = Session::new(A, [B], options).unwrap();
    for _ in 0..3 {
        let batch = s.advance_tick(Byte::default).unwrap().unwrap();
        if s.next_tick() == Tick(3) {
            s.receive(Duration::ZERO, B, &inputs(0, 0, &[0, 5, 0]));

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

#[test]
fn different_tips_share_the_same_buffered_departure_even_after_loss() {
    const C: ClientId = ClientId(6);

    let mut a = Session::<Byte>::new(A, [B, C], Options::default()).unwrap();

    let mut b = Session::<Byte>::new(B, [A, C], Options::default()).unwrap();

    let delayed = inputs(0, 0, &[0, 0, 0, 0, 2]);
    a.receive(Duration::ZERO, C, &delayed);
    b.receive(Duration::ZERO, C, &delayed);
    for _ in 0..3 {
        a.advance_tick(Byte::default).unwrap();
    }
    b.advance_tick(Byte::default).unwrap();
    a.disconnect(C).unwrap();
    // Drop the first departure report so the other peer must rely on a retry.
    while a.pop_outgoing().is_some() {}
    a.handle_timeout(Duration::from_secs(1));
    while let Some(d) = a.pop_outgoing() {
        b.receive(Duration::from_secs(1), A, &d.bytes);
    }
    for s in [&mut a, &mut b] {
        assert_eq!(s.streams[&C].left, Some(Tick(5)));
        while s.next_tick() < Tick(6) {
            s.advance_tick(Byte::default).unwrap().unwrap();
        }
        let final_input = s.history[&Tick(4)]
            .clients
            .iter()
            .find(|v| v.client == C)
            .unwrap();

        assert_eq!(final_input.input, Byte(2));
        assert_eq!(
            s.history[&Tick(5)].membership_changes,
            [MembershipChange::Left(C)]
        );
    }
}

#[test]
fn departure_cannot_revoke_confirmation() {
    let c = ClientId(6);

    let mut s = Session::<Byte>::new(A, [B, c], Options::default()).unwrap();
    for id in [B, c] {
        s.receive(Duration::ZERO, id, &inputs(0, 0, &[1]));
    }
    s.advance_tick(Byte::default).unwrap().unwrap();

    assert_eq!(s.confirmed_until(), Tick(1));
    s.receive(
        Duration::ZERO,
        B,
        &Header::Departure {
            client: c,
            until: Tick(0),
        }
        .bytes(),
    );
    assert!(matches!(
        s.advance_tick(|| unreachable!()),
        Err(AdvanceError::SessionFailed(
            SessionFailure::HistoryUnavailable(Tick(0))
        ))
    ));
}

#[hegel::test]
fn near_valid_duplicates_cannot_ack_or_refresh(tc: TestCase) {
    let value = tc.draw(gs::integers::<u8>());

    let mut s = new();
    s.advance_tick(Byte::default).unwrap();
    s.pop_outgoing().unwrap();
    s.receive(Duration::ZERO, B, &inputs(0, 0, &[value]));
    s.pop_outgoing().unwrap();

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
    s.receive(Duration::from_secs(1), B, &packet);

    assert_eq!(s.peers[&B].last_seen, Some(Duration::ZERO));
    assert_eq!(s.peers[&B].acked, Tick(0));
    assert!(s.pop_outgoing().is_none());

    s.receive(Duration::from_secs(2), B, &inputs(0, 1, &[value, 1]));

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
        disconnect_timeout: Duration::from_millis(tc.draw(gs::integers::<u64>())),
    };
    let session = Session::<Byte>::new(A, [], options);

    let valid = options.max_prediction < 128
        && (64..=options.max_bytes).contains(&options.target_bytes)
        && options.max_bytes < 65536
        && options.disconnect_timeout > Duration::from_millis(500);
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
            SessionCreationError::DisconnectTimeoutTooShort(timeout) => {
                assert!(timeout <= Duration::from_millis(500))
            }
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
    assert!(session.pop_outgoing().is_none());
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

    let result = Session::new(A, reversed, Options::default());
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
        [B],
        Options {
            max_prediction: gap,
            ..Default::default()
        },
    )
    .unwrap();
    s.receive(Duration::ZERO, B, &inputs(0, 0, &[seed]));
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

    let mut s = Session::new(A, [B, c, ClientId(7)], Options::default()).unwrap();
    for _ in 0..8 {
        s.advance_tick(Byte::default).unwrap().unwrap();
    }

    assert!(s.advance_tick(Byte::default).unwrap().is_none());

    let first = tc.draw(gs::integers::<u32>().max_value(7));
    let second = tc.draw(gs::integers::<u32>().max_value(7));
    for (id, index) in [(B, first), (c, second)] {
        let mut delta = vec![0; index as usize];
        delta.push(1);
        s.receive(Duration::ZERO, id, &inputs(0, 0, &delta));
    }

    let batch = s.advance_tick(|| unreachable!()).unwrap().unwrap();

    assert_eq!(batch.start, Tick(first.min(second)));
    assert_eq!(batch.steps.last().unwrap().snapshot_tick, Tick(8));
    assert!(batch.steps.iter().all(|step| !step.needs_checksum));
    assert_eq!(s.next_tick(), Tick(8));
    assert_eq!(s.confirmed_until(), Tick(0));
}

#[hegel::test]
fn checksum_schedule_includes_replayed_snapshots(tc: TestCase) {
    let verify = tc.draw(gs::booleans());
    let distance = tc.draw(gs::integers::<u16>().max_value(12));
    let period = tc.draw(gs::integers::<u32>().min_value(1).max_value(9));

    let mut s = Session::new(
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
fn deadline_removes_only_expired_peers(tc: TestCase) {
    let timeout = Duration::from_millis(tc.draw(gs::integers::<u64>().min_value(501)));

    let mut s = Session::<Byte>::new(
        A,
        [B],
        Options {
            disconnect_timeout: timeout,
            ..Default::default()
        },
    )
    .unwrap();
    s.handle_timeout(Duration::ZERO);
    while s.pop_outgoing().is_some() {}
    s.handle_timeout(Duration::from_nanos(1));

    assert!(s.pop_outgoing().is_none());

    s.handle_timeout(timeout - Duration::from_nanos(1));

    assert!(
        matches!(s.pop_event().unwrap(), Some(Event::Interrupted { client: B, deadline }) if deadline == timeout)
    );
    s.handle_timeout(timeout);

    assert!(matches!(
        s.pop_event().unwrap(),
        Some(Event::Disconnected(B))
    ));
    assert!(s.network_stats(B).is_none());
    assert_eq!(s.next_timeout(), None);
    assert!(s.pop_outgoing().is_none());
    assert!(!s.started_offline());
}

#[hegel::test]
fn repeated_departure_uses_the_shortest_safe_prefix(tc: TestCase) {
    let c = ClientId(9);

    let mut s = Session::new(A, [B, c], Options::default()).unwrap();
    let n = tc.draw(gs::integers::<u32>().max_value(7));
    let m = tc.draw(gs::integers::<u32>().max_value(7));
    s.receive(Duration::ZERO, c, &inputs(0, 0, &[1; 8]));
    for _ in 0..4 {
        s.advance_tick(Byte::default).unwrap().unwrap();
    }

    for until in [n, m, n] {
        let report = Header::Departure {
            client: c,
            until: Tick(until),
        }
        .bytes();
        s.receive(Duration::ZERO, B, &report);
    }

    assert!(matches!(s.pop_event().unwrap(), Some(Event::Disconnected(id)) if id == c));
    assert!(s.pop_event().unwrap().is_none());
    for _ in 4..8 {
        s.advance_tick(Byte::default).unwrap().unwrap();
    }

    let cutoff = n.min(m);
    for (&tick, frame) in &s.history {
        assert_eq!(frame.clients.iter().any(|v| v.client == c), tick.0 < cutoff);
        assert_eq!(
            frame.membership_changes.len(),
            usize::from(tick.0 == cutoff)
        );
    }
}

#[hegel::test]
fn all_negative_leads_and_smoothing(tc: TestCase) {
    let c = ClientId(3);

    let mut s = Session::<Byte>::new(A, [B, c], Options::default()).unwrap();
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
        s.receive(Duration::from_millis(rtt), id, &probe(lead, Duration::ZERO));
    }

    assert_eq!(s.tick_advantage(), -f64::from(x.min(y)));

    s.disconnect(c).unwrap();

    assert_eq!(s.tick_advantage(), -f64::from(x));
    s.handle_timeout(PROBE);
    s.receive(PROBE + Duration::from_millis(20), B, &probe(y, PROBE));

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

    let mut s = Session::new(A, [B, c], Options::default()).unwrap();
    let delay = tc.draw(gs::integers::<u32>().max_value(127));
    s.set_target_input_delay(delay).unwrap();
    s.advance_tick(Byte::default).unwrap();
    while s.pop_outgoing().is_some() {}
    let prefix = tc.draw(gs::integers::<u32>().max_value(129));
    s.receive(Duration::ZERO, B, &Header::Ack(Tick(prefix)).bytes());

    let sent = delay + 1;
    let expected = sent.checked_sub(prefix).unwrap_or(sent);

    assert_eq!(s.network_stats(B).unwrap().unacked_inputs, expected);
    assert_eq!(s.network_stats(c).unwrap().unacked_inputs, sent);
    assert_eq!(s.set_target_input_delay(128), Err(InvalidInputDelay(128)));
    assert_eq!(s.target_input_delay(), delay);
}

#[test]
fn timeouts_must_allow_idle_probes() {
    for millis in [0, 1, 499, 500, 501] {
        let options = Options {
            disconnect_timeout: Duration::from_millis(millis),
            ..Default::default()
        };

        assert_eq!(Session::<Byte>::new(A, [B], options).is_ok(), millis > 500);
    }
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
        [A],
        Options {
            max_prediction: 0,
            ..Default::default()
        },
    )
    .unwrap();
    a.set_target_input_delay(initial).unwrap();
    a.advance_tick(|| held.clone()).unwrap();
    while let Some(packet) = a.pop_outgoing() {
        b.receive(Duration::ZERO, A, &packet.bytes);
    }
    while let Some(packet) = b.pop_outgoing() {
        a.receive(Duration::ZERO, B, &packet.bytes);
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
    while let Some(packet) = a.pop_outgoing() {
        b.receive(Duration::ZERO, A, &packet.bytes);
    }

    for tick in 1..=target + 1 {
        let expected = if (initial..=target).contains(&tick) {
            held.clone()
        } else {
            Byte::default()
        };
        assert_eq!(a.local_input(Tick(tick)), Some(&expected));

        // Send receipts back to the other machine so it can keep sampling.
        while let Some(packet) = b.pop_outgoing() {
            a.receive(Duration::ZERO, B, &packet.bytes);
        }
        while let Some(packet) = a.pop_outgoing() {
            b.receive(Duration::ZERO, A, &packet.bytes);
        }
        let batch = b.advance_tick(Byte::default).unwrap().unwrap();
        assert_eq!(batch.steps[0].inputs.clients[1].input, expected);
        assert_eq!(b.confirmed_until(), Tick(tick + 1));
    }
}

#[hegel::test]
fn local_disconnect_keeps_the_entire_accepted_prefix(tc: TestCase) {
    let received = tc.draw(gs::integers::<u32>().max_value(127));
    let confirmed = tc.draw(gs::integers::<u32>().max_value(received));
    let mut session = new();
    if received > 0 {
        session.receive(
            Duration::ZERO,
            B,
            &inputs(0, 0, &vec![1; received as usize]),
        );
    }
    for _ in 0..confirmed {
        session.advance_tick(Byte::default).unwrap().unwrap();
    }
    assert_eq!(session.confirmed_until(), Tick(confirmed));

    for client in [A, ClientId(999)] {
        assert_eq!(session.disconnect(client), Err(NotActivePeer { client }));
    }
    assert_eq!(session.disconnect(B), Ok(()));
    assert_eq!(session.disconnect(B), Err(NotActivePeer { client: B }));
    assert!(matches!(
        session.pop_event().unwrap(),
        Some(Event::Disconnected(B))
    ));
    assert!(session.pop_event().unwrap().is_none());

    for tick in confirmed..=received {
        let batch = session.advance_tick(Byte::default).unwrap().unwrap();
        assert_eq!(
            batch.steps[0].inputs.clients.len(),
            if tick == received { 1 } else { 2 }
        );
        assert_eq!(
            batch.steps[0].inputs.membership_changes.is_empty(),
            tick != received
        );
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
    let mut session = Session::new(A, [B], Options::default()).unwrap();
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
    assert!(session.pop_outgoing().is_none());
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
        session.events.push_back(Event::Resumed(B));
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
    let cutoff = Tick(tc.draw(gs::integers::<u32>().max_value(1)));
    let bad_replay_first = tc.draw(gs::booleans());
    let c = ClientId(13);
    let mut session = Session::new(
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
        session.receive(Duration::ZERO, id, &inputs(0, 0, &[1, 1]));
    }
    session.advance_tick(Byte::default).unwrap().unwrap();
    session.submit_checksum(Tick(1), 31);
    let batch = session.advance_tick(Byte::default).unwrap().unwrap();
    assert_eq!(batch.steps[0].snapshot_tick, Tick(1));
    assert_eq!(session.confirmed_until(), Tick(1));

    // The worker is recomputing snapshot one. Meanwhile, the network has queued
    // interruption notices and probes. Neither may hide the first fatal error.
    session.handle_timeout(Duration::from_secs(3));
    assert!(!session.events.queue.is_empty());
    assert!(!session.outgoing.0.is_empty());
    if bad_replay_first {
        session.submit_checksum(Tick(1), 32);
    }
    let cause = SessionFailure::HistoryUnavailable(cutoff);

    session.receive(
        Duration::from_secs(3),
        B,
        &Header::Departure {
            client: c,
            until: cutoff,
        }
        .bytes(),
    );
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
    assert!(session.pop_outgoing().is_none());
    assert!(session.next_timeout().is_none());
    assert_eq!(
        session
            .advance_tick(|| panic!("a failed session asked for another sample"))
            .unwrap_err(),
        AdvanceError::SessionFailed(cause)
    );
}
