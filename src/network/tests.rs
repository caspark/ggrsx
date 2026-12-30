use super::*;
use crate::{
    InvalidInputDelay, Rollback,
    tests::{A, B, Byte},
};
use hegel::{TestCase, generators as gs};
use std::num::NonZeroU32;

fn new() -> Network<Byte> {
    Rollback::online(A, A, [B], Options::default()).unwrap().1
}

fn with_first_input() -> Network<Byte> {
    let (mut rollback, mut network) = Rollback::online(A, A, [B], Options::default()).unwrap();
    network.apply(
        rollback
            .advance_tick([], Byte::default)
            .unwrap()
            .assignments
            .unwrap(),
    );
    network
}

fn received(network: &mut Network<Byte>) -> Vec<Byte> {
    network
        .drain_updates()
        .flat_map(|update| match update.0 {
            Fact::Inputs { values, .. } => values,
            _ => panic!("unexpected membership fact"),
        })
        .collect()
}

// Each byte describes which bits changed from the previous tick. For example,
// starting from zero, [4, 1] represents the inputs 4 and 5 because 4 XOR 1 is 5.
fn inputs(start: u32, ack: u32, delta: &[u8]) -> Vec<u8> {
    primary(2, 1, start, ack, delta, &[])
}

// Encode independently of the packet writer. In the two-machine fixture
// B has serial 1 and A has serial 2. In the four-machine fixture D has
// serial 3 and A has serial 4. Only a Primary includes a reverse receipt.
fn primary(
    generation: u64,
    source: u64,
    start: u32,
    ack: u32,
    delta: &[u8],
    extra_frame: &[u8],
) -> Vec<u8> {
    let count = u8::try_from(delta.len()).unwrap() + u8::from(!extra_frame.is_empty());
    let mut packet =
        postcard::to_allocvec(&(0u8, generation, 0u8, source, Tick(start), Tick(ack), count))
            .unwrap();
    packet.extend(frames(delta));
    packet.extend_from_slice(extra_frame);
    packet
}

fn shortcut(start: u32, delta: &[u8]) -> Vec<u8> {
    let count = u8::try_from(delta.len()).unwrap();
    let mut packet =
        postcard::to_allocvec(&(0u8, KD.serial, 1u8, KD.serial, Tick(start), count)).unwrap();
    packet.extend(frames(delta));
    packet
}

fn have(authority: u64, until: Tick) -> Vec<u8> {
    postcard::to_allocvec(&(0u8, authority, 3u8, authority, until)).unwrap()
}

fn frames(delta: &[u8]) -> Vec<u8> {
    let mut packet = Vec::new();
    for &n in delta {
        let record = wire::encode(&[], &[n]);
        packet.push(record.len() as u8);
        packet.extend_from_slice(&record);
    }
    packet
}

#[test]
fn malformed_suffix_does_not_consume_ack_or_baseline() {
    let mut s = with_first_input();
    assert!(!s.receive_datagram(Duration::ZERO, B, &have(2, Tick(1))));

    // B cannot have received tick zero because we have not sent it yet.
    assert_eq!(s.peers[&B].acked, Tick(0));
    s.pop_datagram().unwrap();

    let valid = inputs(0, 1, &[4, 1]);
    for suffix in [&[1, 0xff][..], &[3, 4, 67, 66], &[1, 3], &[0], &[3, 1]] {
        let invalid = primary(2, 1, 0, 1, &[4, 1], suffix);
        assert!(!s.receive_datagram(Duration::ZERO, B, &invalid));

        assert_eq!(s.peers[&B].acked, Tick(0));
        assert_eq!(s.peers[&B].rx.until, Tick(0));
        assert!(s.pop_datagram().is_none());
    }
    assert!(s.receive_datagram(Duration::ZERO, B, &valid));

    assert_eq!(s.peers[&B].acked, Tick(1));
    assert_eq!(received(&mut s)[1], Byte(5));
}

#[test]
fn malformed_runs_are_rejected_before_buffering() {
    let mut s = new();
    let packet = primary(2, 1, 1, 0, &[1, 2], &[1, 0xff]);
    s.receive_datagram(Duration::ZERO, B, &packet);
    assert!(!s.peers[&B].rx.has_pending(Tick(1)));
    assert!(s.pop_datagram().is_none());

    s.receive_datagram(Duration::ZERO, B, &inputs(0, 0, &[4]));
    assert_eq!(s.peers[&B].rx.until, Tick(1));
    s.receive_datagram(Duration::ZERO, B, &inputs(1, 0, &[1, 2]));
    assert_eq!(received(&mut s)[2], Byte(7));
}

#[test]
fn held_suffix_is_atomic_and_retryable() {
    let mut s = new();
    let good = inputs(1, 0, &[1, 2]);

    // A valid literal run expands to two bytes. Only decoding against the
    // missing predecessor reveals a trailing byte after the Byte input.
    let held = primary(2, 1, 1, 0, &[1, 2], &[3, 4, 67, 66]);
    s.receive_datagram(Duration::ZERO, B, &held);
    assert!(s.peers[&B].rx.has_pending(Tick(1)));
    assert!(s.pop_datagram().is_none());

    s.receive_datagram(Duration::ZERO, B, &inputs(0, 0, &[4]));
    assert!(!s.peers[&B].rx.has_pending(Tick(1)));
    assert_eq!(s.peers[&B].rx.until, Tick(1));
    assert!(!s.peers[&B].rx.recent.contains_key(&Tick(1)));
    s.receive_datagram(Duration::ZERO, B, &good);

    assert_eq!(received(&mut s)[2], Byte(7));
    // A conflicting overlap no longer admits even a valid suffix.
    assert!(!s.receive_datagram(Duration::ZERO, B, &inputs(0, 0, &[10, 2, 3, 1])));
    assert!(received(&mut s).is_empty());
    assert!(s.receive_datagram(Duration::ZERO, B, &inputs(0, 0, &[4, 1, 2, 1])));

    assert_eq!(received(&mut s)[0], Byte(6));
}

#[test]
fn skipped_sample_resends_once_even_when_timer_fires() {
    let (mut r, mut s) = Rollback::online(A, A, [B], Options::default()).unwrap();
    r.set_target_input_delay(1).unwrap();
    s.apply(
        r.advance_tick([], Byte::default)
            .unwrap()
            .assignments
            .unwrap(),
    );
    let first = s.pop_datagram().unwrap().bytes;
    r.set_target_input_delay(0).unwrap();
    s.handle_timeout(Duration::ZERO);
    assert!(
        r.advance_tick([], Byte::default)
            .unwrap()
            .assignments
            .is_none()
    );

    assert_eq!(r.effective_input_delay(), 0);
    let packets = std::iter::from_fn(|| s.pop_datagram())
        .filter(|p| p.bytes == first)
        .count();

    assert_eq!(packets, 1);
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
    .bytes(2, None);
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
    let until = s.peers[&B].rx.until;

    assert!(until.0 <= wire::PACKET_RECORDS);
    if until == Tick(0) {
        s.receive_datagram(Duration::ZERO, B, &inputs(0, 0, &[7]));

        assert_eq!(received(&mut s)[0], Byte(7));
    }
}

#[hegel::test]
fn near_valid_duplicates_cannot_ack_or_refresh(tc: TestCase) {
    let value = tc.draw(gs::integers::<u8>());

    let mut s = with_first_input();
    s.pop_datagram().unwrap();
    s.receive_datagram(Duration::ZERO, B, &inputs(0, 0, &[value]));
    s.pop_datagram().unwrap();

    // Truncate a record after its length or partway through its data.
    // Vary how many of the earlier inputs the receiver has already accepted.
    let start = tc.draw(gs::integers::<u32>().max_value(1));
    let len = tc.draw(gs::integers::<u8>().max_value(63));
    let mut truncated = vec![len];
    if len > 0 {
        truncated.push(2 * len);
        truncated.extend(std::iter::repeat_n(9, len as usize - 1));
    }
    let packet = primary(2, 1, start, 1, &[], &truncated);
    assert!(!s.receive_datagram(Duration::from_secs(1), B, &packet));

    assert_eq!(
        s.network_stats(B).unwrap().last_received,
        Some(Duration::ZERO)
    );
    assert_eq!(s.peers[&B].acked, Tick(0));
    assert!(s.pop_datagram().is_none());

    s.receive_datagram(Duration::from_secs(2), B, &inputs(0, 1, &[value, 1]));

    assert_eq!(received(&mut s)[1], Byte(value ^ 1));
    assert_eq!(s.peers[&B].acked, Tick(1));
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
        assert_eq!(s.pop_datagram().unwrap().bytes, probe.bytes(2, None));
        assert_eq!(
            s.next_timeout(),
            Some(now.saturating_add(Duration::from_millis(100)))
        );
    }

    assert_eq!(s.network_stats(B).unwrap().last_received, None);
    assert!(s.pop_event().unwrap().is_none());
}

#[hegel::test]
fn all_negative_leads_and_smoothing(tc: TestCase) {
    let c = ClientId(3);

    let (_, mut s) = Rollback::<Byte>::online(A, A, [B, c], Options::default()).unwrap();
    let x = tc.draw(gs::integers::<u32>().min_value(1).max_value(127));
    let y = tc.draw(gs::integers::<u32>().min_value(1).max_value(127));
    let rtt = tc.draw(gs::integers::<u64>().max_value(200));
    let probe = |remote, sent| {
        Header::Pong {
            tick: Tick(0),
            sent,
            remote: Tick(remote),
        }
        .bytes(3, None)
    };
    s.handle_timeout(Duration::ZERO);
    for (id, lead) in [(B, x), (c, y)] {
        s.receive_datagram(Duration::from_millis(rtt), id, &probe(lead, Duration::ZERO));
    }

    assert_eq!(s.tick_advantage(), -f64::from(x.min(y)));

    s.connection_lost(c);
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

    let (mut r, mut s) = Rollback::online(A, A, [B, c], Options::default()).unwrap();
    let delay = tc.draw(gs::integers::<u32>().max_value(127));
    r.set_target_input_delay(delay).unwrap();
    s.apply(
        r.advance_tick([], Byte::default)
            .unwrap()
            .assignments
            .unwrap(),
    );
    while s.pop_datagram().is_some() {}
    let prefix = tc.draw(gs::integers::<u32>().max_value(129));
    let sent = delay + 1;
    let accepted = s.receive_datagram(Duration::ZERO, B, &have(3, Tick(prefix)));
    assert_eq!(accepted, prefix <= sent);

    let expected = sent.checked_sub(prefix).unwrap_or(sent);

    assert_eq!(s.network_stats(B).unwrap().unacked_inputs, expected);
    assert_eq!(s.network_stats(c).unwrap().unacked_inputs, sent);
    assert_eq!(r.set_target_input_delay(128), Err(InvalidInputDelay(128)));
    assert_eq!(r.target_input_delay(), delay);
}

#[test]
fn rejected_inputs_do_not_clear_a_lockstep_wait() {
    let (r, mut s) = Rollback::<Byte>::online(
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
    assert!(r.waiting_for_input(B));

    s.connection_lost(B);
    assert!(!s.receive_datagram(now, B, &inputs(0, 0, &[1])));
    assert!(s.network_stats(B).is_none());
}

#[test]
fn an_old_receipt_counts_as_contact_without_moving_the_cursor() {
    let mut s = with_first_input();
    s.pop_datagram().unwrap();
    assert!(s.receive_datagram(Duration::ZERO, B, &have(2, Tick(1))));

    let now = Duration::from_secs(1);
    assert!(s.receive_datagram(now, B, &have(2, Tick::ZERO)));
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
    let (mut ra, mut a) = Rollback::online(A, A, [B], Options::default()).unwrap();
    let (mut rb, mut b) = Rollback::<Byte>::online(
        B,
        A,
        [A],
        Options {
            max_prediction: 0,
            ..Default::default()
        },
    )
    .unwrap();
    ra.set_target_input_delay(initial).unwrap();
    a.apply(
        ra.advance_tick([], || held.clone())
            .unwrap()
            .assignments
            .unwrap(),
    );
    while let Some(packet) = a.pop_datagram() {
        b.receive_datagram(Duration::ZERO, A, &packet.bytes);
    }
    while let Some(packet) = b.pop_datagram() {
        a.receive_datagram(Duration::ZERO, B, &packet.bytes);
    }

    let first = rb
        .advance_tick(b.drain_updates(), Byte::default)
        .unwrap()
        .batch
        .unwrap();
    let expected = if initial == 0 {
        held.clone()
    } else {
        Byte::default()
    };
    assert_eq!(first.steps[0].inputs.clients[1].input, expected);

    ra.set_target_input_delay(target).unwrap();
    a.apply(
        ra.advance_tick([], Byte::default)
            .unwrap()
            .assignments
            .unwrap(),
    );
    while let Some(packet) = a.pop_datagram() {
        b.receive_datagram(Duration::ZERO, A, &packet.bytes);
    }

    for tick in 1..=target + 1 {
        let expected = if (initial..=target).contains(&tick) {
            held.clone()
        } else {
            Byte::default()
        };
        assert_eq!(ra.local_input(Tick(tick)), Some(&expected));

        // Exercise the next encoding even after the first inputs were retired.
        while let Some(packet) = b.pop_datagram() {
            a.receive_datagram(Duration::ZERO, B, &packet.bytes);
        }
        while let Some(packet) = a.pop_datagram() {
            b.receive_datagram(Duration::ZERO, A, &packet.bytes);
        }
        let batch = rb
            .advance_tick(b.drain_updates(), Byte::default)
            .unwrap()
            .batch
            .unwrap();
        assert_eq!(batch.steps[0].inputs.clients[1].input, expected);
        assert_eq!(rb.confirmed_until(), Tick(tick + 1));
    }
}

#[test]
fn held_receipts_follow_validation_including_overlapping_retries() {
    for covered in 1..=3 {
        let mut n = with_first_input();
        n.pop_datagram().unwrap();

        // The initial datagram has an older receipt than the held successor.
        // The retry may overlap the successor or even cover it completely.
        assert!(!n.receive_datagram(Duration::ZERO, B, &inputs(1, 1, &[2, 4])));
        assert!(!n.receive_datagram(Duration::ZERO, B, &inputs(1, 0, &[2, 4])));
        assert!(!n.receive_datagram(Duration::ZERO, B, &inputs(1, 0, &[2])));
        assert_eq!(n.network_stats(B).unwrap().acked_until, Tick(0));
        assert!(n.receive_datagram(Duration::ZERO, B, &inputs(0, 0, &[1, 2, 4][..covered])));
        assert_eq!(n.network_stats(B).unwrap().acked_until, Tick(1));
        assert!(n.output.records.is_empty());
        assert_eq!(received(&mut n), [Byte(1), Byte(3), Byte(7)]);
    }
}

#[test]
fn timer_resumes_held_ack_but_sealing_discards_the_gap() {
    for seal in [false, true] {
        let mut n = with_first_input();
        n.pop_datagram().unwrap();
        assert!(!n.receive_datagram(Duration::ZERO, B, &inputs(128, 1, &[1])));
        assert!(n.receive_datagram(Duration::ZERO, B, &inputs(0, 0, &[0; 128])));
        assert_eq!(n.network_stats(B).unwrap().acked_until, Tick(0));
        assert!(n.peers[&B].rx.ready());
        assert_eq!(received(&mut n).len(), 128);

        if seal {
            n.connection_lost(B);
        }
        n.handle_timeout(Duration::from_secs(1));
        if seal {
            assert!(matches!(
                n.drain_updates().collect::<Vec<_>>().as_slice(),
                [NetworkUpdate(Fact::Left {
                    key: Key { id: B, serial: 1 },
                    end: Tick(128)
                })]
            ));
            assert!(n.pop_datagram().is_none());
        } else {
            assert_eq!(n.network_stats(B).unwrap().acked_until, Tick(1));
            assert_eq!(received(&mut n), [Byte(1)]);
        }
    }
}

#[test]
fn invalid_held_suffix_cannot_ack_or_publish_any_part() {
    let mut n = with_first_input();
    n.pop_datagram().unwrap();
    let held = primary(2, 1, 1, 1, &[1], &[3, 4, 67, 66]);
    assert!(!n.receive_datagram(Duration::ZERO, B, &held));
    assert!(n.receive_datagram(Duration::ZERO, B, &inputs(0, 0, &[4])));
    assert_eq!(received(&mut n), [Byte(4)]);
    assert_eq!(n.network_stats(B).unwrap().acked_until, Tick(0));
    assert!(n.receive_datagram(Duration::ZERO, B, &inputs(1, 1, &[1])));
    assert_eq!(received(&mut n), [Byte(5)]);
    assert_eq!(n.network_stats(B).unwrap().acked_until, Tick(1));
}

#[test]
fn maximum_delay_and_prediction_fill_the_pair_window_without_a_receipt() {
    let options = Options {
        max_prediction: 127,
        ..Options::default()
    };
    let (mut ra, mut a) = Rollback::online(A, A, [B], options).unwrap();
    let (mut rb, mut b) = Rollback::online(B, A, [A], options).unwrap();
    ra.set_target_input_delay(127).unwrap();
    rb.set_target_input_delay(127).unwrap();

    // Neither side receives anything until B has predicted the full window
    // and sampled once more on the first stall.
    for i in 0..128 {
        let attempt = rb.advance_tick([], || Byte(i as u8)).unwrap();
        b.apply(attempt.assignments.unwrap());
        assert_eq!(attempt.batch.is_some(), i < 127);
        if let Some(progress) = rb.take_progress().unwrap() {
            b.apply(progress);
        }
    }
    while let Some(packet) = b.pop_datagram() {
        assert!(a.receive_datagram(Duration::ZERO, B, &packet.bytes));
    }
    assert_eq!(a.network_stats(B).unwrap().received_until, Tick(255));
    assert!(!a.receive_datagram(Duration::ZERO, B, &inputs(255, 0, &[0])));

    for i in 0..383 {
        let attempt = ra
            .advance_tick(a.drain_updates(), || Byte(i as u8))
            .unwrap();
        a.apply(attempt.assignments.unwrap());
        assert_eq!(attempt.batch.is_some(), i < 382);
        if let Some(progress) = ra.take_progress().unwrap() {
            a.apply(progress);
        }
    }
    assert_eq!(a.output.records.len(), 510);
    assert_eq!(a.network_stats(B).unwrap().unacked_inputs, 510);
    assert!(
        ra.advance_tick([], || unreachable!())
            .unwrap()
            .batch
            .is_none()
    );

    // Lose every packet, then deliver the timed retransmission. Each packet
    // must obey the independent 128-record work limit.
    while a.pop_datagram().is_some() {}
    a.handle_timeout(RESEND);
    while let Some(packet) = a.pop_datagram() {
        assert!(b.receive_datagram(RESEND, A, &packet.bytes));
    }
    assert_eq!(b.network_stats(A).unwrap().received_until, Tick(510));
    assert_eq!(b.network_stats(A).unwrap().unacked_inputs, 0);
    assert_eq!(received(&mut b).len(), 510);
    while let Some(packet) = b.pop_datagram() {
        assert!(a.receive_datagram(RESEND, B, &packet.bytes));
    }
    assert!(a.output.records.is_empty());
}

#[test]
fn donor_suffix_outlives_retransmission_and_old_contacts_never_move_time_back() {
    let (mut r, mut n) = Rollback::online(A, A, [B], Options::default()).unwrap();
    for tick in 0..2 * HISTORY {
        let now = Duration::from_millis(tick.into());
        assert!(n.receive_datagram(now, B, &inputs(tick, tick, &[1])));
        let attempt = r.advance_tick(n.drain_updates(), Byte::default).unwrap();
        n.apply(attempt.assignments.unwrap());
        n.apply(r.take_progress().unwrap().unwrap());
        while n.pop_datagram().is_some() {}

        let retained = &n.peers[&B].rx.recent;
        assert_eq!(retained.len(), (tick + 1).min(HISTORY + LEAD) as usize);
        assert_eq!(
            retained.first_key_value().unwrap().0,
            &Tick((tick + 1).saturating_sub(HISTORY + LEAD))
        );
        assert_eq!(n.output.records.len(), 1);
        assert!(n.receive_datagram(Duration::ZERO, B, &have(2, Tick(tick))));
        assert_eq!(n.network_stats(B).unwrap().last_received, Some(now));
    }
    assert_eq!(r.confirmed_until(), Tick(2 * HISTORY));
}

const C: ClientId = ClientId(8);
const D: ClientId = ClientId(73);

const KC: Key = Key { id: C, serial: 1 };

const KB: Key = Key { id: B, serial: 2 };

const KD: Key = Key { id: D, serial: 3 };

fn mesh(id: ClientId) -> Network<Byte> {
    Rollback::online(
        id,
        A,
        [A, B, C, D].into_iter().filter(|&peer| peer != id),
        Options::default(),
    )
    .unwrap()
    .1
}

fn control(from: &mut Network<Byte>, to: &mut Network<Byte>) -> Vec<u8> {
    let bytes = from
        .pop_reliable(to.local)
        .expect("missing control message");
    to.receive_reliable(from.local, &bytes);
    to.events.check().unwrap();
    bytes
}

#[test]
fn a_voluntary_end_precedes_reports_but_missing_inputs_precede_the_end() {
    let mut host = mesh(A);
    let mut b = mesh(B);
    let mut c = mesh(C);
    let (mut rollback, mut d) = Rollback::online(D, A, [A, B, C], Options::default()).unwrap();
    rollback.set_target_input_delay(2).unwrap();
    let attempt = rollback.advance_tick([], || Byte(7)).unwrap();
    d.apply(attempt.assignments.unwrap());
    while let Some(packet) = d.pop_datagram() {
        assert_eq!(packet.destination, A);
        assert!(host.receive_datagram(Duration::ZERO, D, &packet.bytes));
    }
    while let Some(packet) = host.pop_datagram() {
        if packet.destination == B {
            assert!(b.receive_datagram(Duration::ZERO, A, &packet.bytes));
        }
    }
    for n in [&mut host, &mut b] {
        assert_eq!(received(n), [Byte(0), Byte(0), Byte(7)]);
    }

    // No receipt or simulation progress has reached D's network.
    d.leave();
    assert_eq!(control(&mut d, &mut host), [5, 3]);
    assert!(matches!(
        host.updates.as_slice(),
        [NetworkUpdate(Fact::Left {
            key: KD,
            end: Tick(3)
        })]
    ));
    assert_eq!(control(&mut host, &mut b), [0, D.0 as u8, 3, 3, 0, 1, 1, 0]);
    assert!(matches!(
        b.updates.as_slice(),
        [NetworkUpdate(Fact::Left {
            key: KD,
            end: Tick(3)
        })]
    ));
    control(&mut host, &mut c);
    assert!(c.updates.is_empty());
    assert!(!c.receive_datagram(Duration::ZERO, D, &shortcut(0, &[0, 0, 7])));

    assert_eq!(
        control(&mut c, &mut host),
        Message::Report(KD, Tick(0)).bytes()
    );
    assert!(host.pop_reliable(C).is_none());
    assert_eq!(
        control(&mut b, &mut host),
        Message::Report(KD, Tick(3)).bytes()
    );
    for _ in 0..3 {
        control(&mut host, &mut c);
    }
    assert_eq!(received(&mut c), [Byte(0), Byte(0), Byte(7)]);
    for guest in [&mut b, &mut c] {
        assert_eq!(
            control(&mut host, guest),
            Message::Commit(KD, Tick(3)).bytes()
        );
    }
    for n in [&mut host, &mut b, &mut c] {
        assert!(matches!(
            n.updates.as_slice(),
            [NetworkUpdate(Fact::Left {
                key: KD,
                end: Tick(3)
            })]
        ));
    }
}

#[test]
fn losing_a_blocked_reporter_finishes_recovery_without_repeating_the_end() {
    let mut host = mesh(A);
    let mut b = mesh(B);
    let mut d = mesh(D);
    d.leave();
    control(&mut d, &mut host);
    control(&mut host, &mut b);
    control(&mut b, &mut host);
    assert!(host.pop_reliable(B).is_none());

    host.connection_lost(C);
    assert_eq!(
        control(&mut host, &mut b),
        Message::Stop(KC, Tick(0), Departure::Lost, false, Some(Tick::ZERO)).bytes()
    );
    assert_eq!(
        control(&mut host, &mut b),
        Message::Commit(KD, Tick(0)).bytes()
    );
    for n in [&host, &b] {
        assert!(matches!(
            n.updates.as_slice(),
            [NetworkUpdate(Fact::Left {
                key: KD,
                end: Tick(0)
            })]
        ));
    }
}

#[test]
fn mismatched_leave_counts_use_the_longest_recovered_prefix() {
    for declared in [0, 2, u32::MAX] {
        let mut host = mesh(A);
        let mut b = mesh(B);
        assert!(host.receive_datagram(Duration::ZERO, D, &primary(4, KD.serial, 0, 0, &[1], &[])));
        assert!(b.receive_datagram(Duration::ZERO, D, &shortcut(0, &[1, 3])));
        host.receive_reliable(D, &Message::Leave(Tick(declared)).bytes());
        assert_eq!(
            control(&mut host, &mut b),
            Message::Stop(KD, Tick(1), Departure::Left, false, Some(Tick::ZERO)).bytes()
        );
        assert_eq!(received(&mut host), [Byte(1)]);
        assert_eq!(received(&mut b), [Byte(1), Byte(2)]);

        control(&mut b, &mut host);
        control(&mut b, &mut host);
        assert_eq!(received(&mut host), [Byte(2)]);
        host.connection_lost(C);
        assert_eq!(
            control(&mut host, &mut b),
            Message::Stop(KC, Tick(0), Departure::Lost, false, Some(Tick::ZERO)).bytes()
        );
        assert_eq!(
            control(&mut host, &mut b),
            Message::Commit(KD, Tick(2)).bytes()
        );
        for n in [&host, &b] {
            assert!(matches!(
                n.updates.as_slice(),
                [NetworkUpdate(Fact::Left {
                    key: KD,
                    end: Tick(2)
                })]
            ));
        }
    }
}

#[test]
fn an_initial_stream_cannot_lose_its_origin_even_before_its_first_input() {
    let mut guest = mesh(B);
    guest.receive_reliable(
        A,
        &Message::Stop(KD, Tick::ZERO, Departure::Lost, false, None).bytes(),
    );
    assert_eq!(
        guest.pop_event().unwrap_err(),
        SessionFailure::InvalidControl(A)
    );
    assert!(guest.updates.is_empty());
}

#[test]
fn only_a_voluntary_stop_can_announce_a_final_end() {
    for reason in [Departure::Kicked, Departure::Lost] {
        let mut guest = mesh(B);
        guest.receive_reliable(
            A,
            &Message::Stop(KD, Tick(0), reason, true, Some(Tick::ZERO)).bytes(),
        );
        assert_eq!(
            guest.pop_event().unwrap_err(),
            SessionFailure::InvalidControl(A)
        );
        assert!(guest.updates.is_empty());
    }
}

#[test]
fn a_final_end_cannot_shorten_a_prefix_or_change_at_commit() {
    let mut guest = mesh(B);
    assert!(guest.receive_datagram(Duration::ZERO, D, &shortcut(0, &[1])));
    guest.receive_reliable(
        A,
        &Message::Stop(KD, Tick(0), Departure::Left, true, Some(Tick::ZERO)).bytes(),
    );
    assert_eq!(
        guest.pop_event().unwrap_err(),
        SessionFailure::InconsistentRecovery
    );
    assert!(matches!(
        guest.updates.as_slice(),
        [NetworkUpdate(Fact::Inputs { .. })]
    ));

    for end in [0, 2] {
        for caught_up in [false, true] {
            let mut guest = mesh(B);
            if caught_up {
                assert!(guest.receive_datagram(Duration::ZERO, D, &shortcut(0, &[1])));
            }
            guest.receive_reliable(
                A,
                &Message::Stop(KD, Tick(1), Departure::Left, true, Some(Tick::ZERO)).bytes(),
            );
            guest.pop_reliable(A).unwrap();
            guest.receive_reliable(A, &Message::Commit(KD, Tick(end)).bytes());
            assert_eq!(
                guest.pop_event().unwrap_err(),
                SessionFailure::InconsistentRecovery
            );
        }
    }
}

#[test]
fn valid_repairs_past_a_final_end_contradict_it_in_either_direction() {
    for malformed in [false, true] {
        let mut host = mesh(A);
        let mut guest = mesh(B);
        let mut d = mesh(D);
        d.leave();
        control(&mut d, &mut host);
        control(&mut host, &mut guest);
        guest.pop_reliable(A).unwrap();

        let mut data = Message::Data(KD, Tick(0)).bytes();
        data.extend_from_slice(&frames(&[1]));
        if malformed {
            data.push(0);
        }
        for (n, sender) in [(&mut host, B), (&mut guest, A)] {
            n.receive_reliable(sender, &data);
            let expected = if malformed {
                SessionFailure::InvalidControl(sender)
            } else {
                SessionFailure::InconsistentRecovery
            };
            assert_eq!(n.pop_event().unwrap_err(), expected);
            assert!(matches!(
                n.updates.as_slice(),
                [NetworkUpdate(Fact::Left {
                    key: KD,
                    end: Tick(0)
                })]
            ));
        }
    }
}

#[test]
fn overlapping_uploads_survive_loss_before_the_report() {
    for copied in 0..=5 {
        let mut host = mesh(A);
        let mut b = mesh(B);
        let mut c = mesh(C);
        let delta = [3, 4, 5, 6, 7];
        assert!(b.receive_datagram(Duration::ZERO, D, &shortcut(0, &delta)));
        assert!(c.receive_datagram(Duration::ZERO, D, &shortcut(0, &delta[..3])));
        host.kick(D).unwrap();
        control(&mut host, &mut b);
        control(&mut host, &mut c);
        assert!(!c.receive_datagram(Duration::ZERO, D, &shortcut(3, &delta[3..])));

        for _ in 0..copied {
            control(&mut b, &mut host);
        }
        // C still starts at the original Stop count. B may already have
        // supplied a prefix, including a longer one than C can report.
        host.connection_lost(B);
        for _ in 0..3 {
            control(&mut c, &mut host);
        }
        assert!(
            host.updates
                .iter()
                .all(|u| matches!(u.0, Fact::Inputs { .. }))
        );
        assert_eq!(
            control(&mut c, &mut host),
            Message::Report(KD, Tick(3)).bytes()
        );
        let end = Tick(copied.max(3));
        assert!(
            matches!(host.updates.last(), Some(NetworkUpdate(Fact::Left { key: KD, end: e })) if *e == end)
        );

        // The second Stop can precede the first Commit. No repeated Stop for D.
        assert_eq!(
            control(&mut host, &mut c),
            Message::Stop(KB, Tick(0), Departure::Lost, false, Some(Tick::ZERO)).bytes()
        );
        control(&mut c, &mut host);
        for index in 3..copied {
            let bytes = control(&mut host, &mut c);
            let mut expected = Message::Data(KD, Tick(index)).bytes();
            expected.extend_from_slice(&frames(&[delta[index as usize]]));
            assert_eq!(bytes, expected);
        }
        assert_eq!(control(&mut host, &mut c), Message::Commit(KD, end).bytes());
        assert_eq!(
            control(&mut host, &mut c),
            Message::Commit(KB, Tick(0)).bytes()
        );
        assert!(host.pop_reliable(C).is_none());

        for n in [&mut host, &mut c] {
            let mut prefix = Vec::new();
            let mut ends = Vec::new();
            for update in n.drain_updates() {
                match update.0 {
                    Fact::Inputs {
                        key, start, values, ..
                    } => {
                        assert_eq!(key, KD);
                        assert_eq!(start.0 as usize, prefix.len());
                        prefix.extend(values);
                    }
                    Fact::Left { key, end } => ends.push((key.id, end)),
                    _ => panic!("unexpected admission"),
                }
            }
            assert_eq!(
                prefix,
                [Byte(3), Byte(7), Byte(2), Byte(4), Byte(3)][..end.0 as usize]
            );
            assert_eq!(ends, [(D, end), (B, Tick(0))]);
        }
    }
}

#[test]
fn a_committed_download_survives_the_donors_departure() {
    let mut host = mesh(A);
    let mut b = mesh(B);
    let mut c = mesh(C);
    assert!(b.receive_datagram(Duration::ZERO, D, &shortcut(0, &[1, 3, 1])));
    host.connection_lost(D);
    control(&mut host, &mut b);
    control(&mut host, &mut c);
    control(&mut c, &mut host);
    for _ in 0..4 {
        control(&mut b, &mut host);
    }
    control(&mut host, &mut c);
    host.connection_lost(B);
    for _ in 0..2 {
        control(&mut host, &mut c);
    }
    assert_eq!(received(&mut c), [Byte(1), Byte(2), Byte(3)]);
    assert_eq!(
        control(&mut host, &mut c),
        Message::Commit(KD, Tick(3)).bytes()
    );
    assert_eq!(
        control(&mut host, &mut c),
        Message::Stop(KB, Tick(0), Departure::Lost, false, Some(Tick::ZERO)).bytes()
    );
}

#[test]
fn bad_control_never_commits_a_partial_repair() {
    let mut trailing = Message::Data(KD, Tick(0)).bytes();
    trailing.extend_from_slice(&frames(&[1, 2]));
    let mut bad_value = Message::Data(KD, Tick(0)).bytes();
    bad_value.extend_from_slice(&[3, 4, 66, 67]);
    let mut extra = Message::Report(KD, Tick(0)).bytes();
    extra.push(1);
    for bytes in [
        trailing,
        bad_value,
        extra,
        vec![0; 65536],
        Message::Data(KD, Tick(1)).bytes(),
        Message::Report(KD, Tick(1)).bytes(),
        Message::Report(KC, Tick(0)).bytes(),
        Message::Commit(KD, Tick(0)).bytes(),
        Message::Report(Key { id: D, serial: 4 }, Tick(0)).bytes(),
        Message::Kicked.bytes(),
    ] {
        let mut host = mesh(A);
        host.connection_lost(D);
        host.pop_reliable(B).unwrap();
        host.receive_reliable(B, &bytes);
        assert_eq!(
            host.pop_event().unwrap_err(),
            SessionFailure::InvalidControl(B)
        );
        assert!(host.updates.is_empty());
        assert!(host.pop_reliable(C).is_none());
    }
}

#[test]
fn upload_and_download_require_their_own_ordered_predecessors() {
    let mut host = mesh(A);
    host.connection_lost(D);
    host.receive_reliable(B, &Message::Report(KD, Tick(0)).bytes());
    assert_eq!(
        host.pop_event().unwrap_err(),
        SessionFailure::InvalidControl(B)
    );

    for (message, send_report) in [
        (
            Message::Stop(KD, Tick(0), Departure::Kicked, false, Some(Tick::ZERO)),
            false,
        ),
        (Message::Commit(KD, Tick(0)), false),
        (Message::Commit(KD, Tick(1)), true),
        (Message::Commit(KD, Tick(0)), true),
    ] {
        let mut guest = mesh(B);
        guest.receive_reliable(
            A,
            &Message::Stop(KD, Tick(1), Departure::Lost, false, Some(Tick::ZERO)).bytes(),
        );
        if send_report {
            guest.pop_reliable(A).unwrap();
        }
        guest.receive_reliable(A, &message.bytes());
        assert_eq!(
            guest.pop_event().unwrap_err(),
            SessionFailure::InvalidControl(A)
        );
        assert!(guest.updates.is_empty());
    }
}

#[test]
fn each_donor_must_upload_the_original_range_once() {
    for conflict in [true, false] {
        let mut host = mesh(A);
        let mut b = mesh(B);
        let mut c = mesh(C);
        b.receive_datagram(Duration::ZERO, D, &shortcut(0, &[1]));
        c.receive_datagram(Duration::ZERO, D, &shortcut(0, &[2]));
        host.connection_lost(D);
        control(&mut host, &mut b);
        control(&mut host, &mut c);
        let data = control(&mut b, &mut host);
        assert_eq!(received(&mut host), [Byte(1)]);
        let id = if conflict {
            host.receive_reliable(C, &c.pop_reliable(A).unwrap());
            C
        } else {
            host.receive_reliable(B, &data);
            B
        };
        assert_eq!(
            host.pop_event().unwrap_err(),
            SessionFailure::InvalidControl(id)
        );
        assert!(host.updates.is_empty());
    }
}

#[test]
fn a_guest_cannot_extend_a_sealed_stream_beyond_the_repair_window() {
    let mut host = mesh(A);
    host.connection_lost(D);
    host.pop_reliable(B).unwrap();
    for i in 0..=HISTORY {
        let mut bytes = Message::Data(KD, Tick(i)).bytes();
        bytes.extend_from_slice(&frames(&[1]));
        host.receive_reliable(B, &bytes);
        if i < HISTORY {
            host.events.check().unwrap();
        }
    }
    assert_eq!(
        host.pop_event().unwrap_err(),
        SessionFailure::InvalidControl(B)
    );
    assert_eq!(host.updates.len(), HISTORY as usize);
}

#[test]
fn event_overflow_and_invalid_control_preempt_notices_and_late_work() {
    for overflow in [false, true] {
        let (mut r, mut host) = Rollback::online(A, A, [B, C], Options::default()).unwrap();
        let attempt = r.advance_tick([], Byte::default).unwrap();
        host.apply(attempt.assignments.unwrap());
        host.handle_timeout(Duration::ZERO);
        host.observe_checksum(B, Tick(1), 31);
        host.observe_checksum(C, Tick(1), 32);
        assert!(!host.events.queue.is_empty());
        if overflow {
            for _ in 0..4096 {
                host.events.push_back(Event::SessionEnded);
            }
        }
        host.receive_reliable(B, &[]);
        host.receive_reliable(C, &[]);
        let cause = if overflow {
            SessionFailure::EventOverflow
        } else {
            SessionFailure::InvalidControl(B)
        };
        assert_eq!(host.pop_event().unwrap_err(), cause);
        host.apply(r.take_progress().unwrap().unwrap());
        host.handle_timeout(Duration::MAX);
        assert_eq!(host.next, Tick(0));
        assert_eq!(host.pop_event().unwrap_err(), cause);
        assert!(host.pop_datagram().is_none());
        assert!(host.next_timeout().is_none());
    }
}

#[test]
fn departed_checksums_cannot_displace_or_contradict_survivors() {
    let mut host = mesh(A);
    host.observe_checksum(C, Tick(1), 10);
    for tick in 2..=130 {
        host.observe_checksum(D, Tick(tick), 20);
    }
    host.connection_lost(D);
    host.observe_checksum(B, Tick(2), 30);
    host.observe_checksum(A, Tick(1), 11);
    host.connection_lost(C);
    host.observe_checksum(A, Tick(2), 31);

    assert!(matches!(
        host.pop_event().unwrap(),
        Some(Event::Disconnected { client: D, .. })
    ));
    assert!(matches!(
        host.pop_event().unwrap(),
        Some(Event::Desync(Desync {
            tick: Tick(1),
            first: (C, 10),
            second: (A, 11)
        }))
    ));
    assert!(matches!(
        host.pop_event().unwrap(),
        Some(Event::Disconnected { client: C, .. })
    ));
    assert!(matches!(
        host.pop_event().unwrap(),
        Some(Event::Desync(Desync {
            tick: Tick(2),
            first: (B, 30),
            second: (A, 31)
        }))
    ));
    assert!(host.pop_event().unwrap().is_none());
}

#[test]
fn checksum_backlogs_count_reports_not_ticks_and_membership_goes_first() {
    let options = Options {
        checksum_interval: NonZeroU32::new(1000),
        ..Options::default()
    };
    let (_, mut guest) = Rollback::<Byte>::online(B, A, [A, C], options).unwrap();
    let (_, mut host) = Rollback::<Byte>::online(A, A, [B, C], options).unwrap();
    for tick in 1..=130 {
        guest.observe_checksum(B, Tick(tick * 1000), tick.into());
        host.observe_checksum(C, Tick(tick * 1000), tick.into());
    }
    guest.receive_reliable(
        A,
        &Message::Stop(KC, Tick(0), Departure::Left, false, Some(Tick::ZERO)).bytes(),
    );
    assert_eq!(
        guest.pop_reliable(A).unwrap(),
        Message::Report(KC, Tick(0)).bytes()
    );
    for tick in 3..=130 {
        assert_eq!(
            guest.pop_reliable(A).unwrap(),
            Message::Checksum(Tick(tick * 1000), tick.into()).bytes()
        );
    }
    assert!(guest.pop_reliable(A).is_none());

    host.peers.get_mut(&B).unwrap().sent_until = Tick(3000);
    for tick in [2000, 3000] {
        host.receive_reliable(B, &Message::Checksum(Tick(tick), 0).bytes());
    }
    assert!(matches!(
        host.pop_event().unwrap(),
        Some(Event::Desync(Desync {
            tick: Tick(3000),
            first: (C, 3),
            second: (B, 0)
        }))
    ));
    assert!(host.pop_event().unwrap().is_none());
    host.receive_reliable(B, &Message::Checksum(Tick(4000), 0).bytes());
    assert_eq!(
        host.pop_event().unwrap_err(),
        SessionFailure::InvalidControl(B)
    );
}

#[test]
fn probes_use_completed_progress_even_when_assignments_precede_execution() {
    let (mut r, mut n) = Rollback::online(A, A, [B], Options::default()).unwrap();
    r.set_target_input_delay(127).unwrap();
    let attempt = r.advance_tick([], Byte::default).unwrap();
    n.apply(attempt.assignments.unwrap());
    assert_eq!(r.next_tick(), Tick(1));
    assert_eq!(n.output.until, Tick(128));
    n.handle_timeout(Duration::ZERO);
    assert_eq!(
        n.pop_datagram().unwrap().bytes,
        Header::Ping {
            sent: Duration::ZERO,
            tick: Tick(0)
        }
        .bytes(2, None)
    );
    n.apply(r.take_progress().unwrap().unwrap());
    n.handle_timeout(PROBE);
    assert_eq!(
        n.pop_datagram().unwrap().bytes,
        Header::Ping {
            sent: PROBE,
            tick: Tick(1)
        }
        .bytes(2, None)
    );
}

#[test]
fn missing_assignments_and_backwards_progress_stop_the_network() {
    for missing in [false, true] {
        let (mut r, mut n) = Rollback::online(A, A, [B], Options::default()).unwrap();
        let a = r
            .advance_tick([], Byte::default)
            .unwrap()
            .assignments
            .unwrap();
        let earlier = r.take_progress().unwrap().unwrap();
        let b = r
            .advance_tick([], Byte::default)
            .unwrap()
            .assignments
            .unwrap();
        if !missing {
            n.apply(a);
        }
        n.apply(b);
        if !missing {
            n.apply(r.take_progress().unwrap().unwrap());
            n.apply(earlier);
        }
        assert_eq!(n.pop_event().unwrap_err(), SessionFailure::InvalidHandoff);
        assert!(n.pop_datagram().is_none());
    }
}

#[test]
fn authority_exit_preserves_owed_kick_and_suppresses_late_eof() {
    let mut host = mesh(A);
    let mut b = mesh(B);
    let mut c = mesh(C);
    host.kick(B).unwrap();
    host.leave();
    host.leave();
    assert_eq!(control(&mut host, &mut b), Message::Kicked.bytes());
    assert_eq!(control(&mut host, &mut c), Message::End.bytes());
    b.connection_lost(A);
    c.connection_lost(A);
    assert!(matches!(b.pop_event().unwrap(), Some(Event::Kicked)));
    assert!(matches!(c.pop_event().unwrap(), Some(Event::SessionEnded)));
    assert!(host.pop_reliable(B).is_none());
    assert!(host.pop_reliable(C).is_none());
    assert!(host.next_timeout().is_none());
}

#[test]
fn incompatible_reports_fail_without_blaming_the_last_reporter() {
    let mut host = mesh(A);
    assert!(host.receive_datagram(Duration::ZERO, D, &primary(4, KD.serial, 0, 0, &[7], &[])));
    host.connection_lost(D);
    host.pop_reliable(B).unwrap();
    host.pop_reliable(C).unwrap();

    // Both guests are individually within one history window of the host,
    // but the furthest donor and the slowest recipient cannot both be right.
    for i in 1..=HISTORY {
        let mut bytes = Message::Data(KD, Tick(i)).bytes();
        bytes.extend_from_slice(&frames(&[1]));
        host.receive_reliable(B, &bytes);
    }
    host.receive_reliable(B, &Message::Report(KD, Tick(HISTORY + 1)).bytes());
    host.events.check().unwrap();
    host.receive_reliable(C, &Message::Report(KD, Tick(0)).bytes());
    assert_eq!(
        host.pop_event().unwrap_err(),
        SessionFailure::InconsistentRecovery
    );
    assert!(host.pop_reliable(C).is_none());
    assert!(host.drain_updates().next().is_none());
}
