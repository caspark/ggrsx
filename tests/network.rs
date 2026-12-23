use ggrsx::*;
use hegel::{TestCase, generators as gs};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, time::Duration};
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

/// Schedule each datagram independently. Once the generated impairment trace
/// ends, delivery recovers. There is no wall clock or thread ordering here.
#[hegel::test]
fn delivery_recovers(tc: TestCase) {
    let trace = tc.draw(gs::vecs(gs::integers::<u8>()).max_size(100));
    let delays = [
        tc.draw(gs::integers::<u32>().max_value(30)),
        tc.draw(gs::integers::<u32>().max_value(30)),
    ];
    let mut sessions = pair(Options::default());
    let mut scheduled = BTreeMap::<u64, Vec<(usize, Vec<u8>)>>::new();
    let mut samples = [0u32; 2];
    let mut decisions = trace.iter().copied();
    for (s, d) in sessions.iter_mut().zip(delays) {
        s.set_input_delay(d).unwrap();
    }
    for step in 0..500 {
        let now = Duration::from_millis(step * 16);
        for (dest, bytes) in scheduled.remove(&step).unwrap_or_default() {
            sessions[dest].receive(now, IDS[1 - dest], &bytes);
        }
        for (i, s) in sessions.iter_mut().enumerate() {
            s.handle_timeout(now);
            assert!(s.pop_event().is_none());
            let tick = s.next_tick().0;
            if let Some(values) = s
                .advance_tick(|| {
                    samples[i] += 1;
                    Pad(samples[i])
                })
                .unwrap()
            {
                assert_eq!(values.clients.len(), 2);
                for (v, j) in values.clients.iter().zip([1, 0]) {
                    assert_eq!(v.client, IDS[j]);
                    assert_eq!(v.input, Pad((tick + 1).saturating_sub(delays[j])));
                }
            }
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
    assert!(matches!(a.pop_event(), Some(Event::Interrupted { .. })));
    a.receive(
        start + Duration::from_secs(3),
        IDS[1],
        &b.pop_outgoing().unwrap().bytes,
    );
    assert!(matches!(a.pop_event(), Some(Event::Resumed(_))));
    assert_eq!(
        a.network_stats(IDS[1]).unwrap().round_trip,
        Some(Duration::from_secs(3))
    );
    a.handle_timeout(start + Duration::from_secs(8));
    assert!(matches!(a.pop_event(), Some(Event::Disconnected(_))));
    assert_eq!(a.next_timeout(), None);
}
