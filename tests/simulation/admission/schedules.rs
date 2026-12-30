//! Variable delays persist for the fault interval, not a packet count.
//! Only writes in the same reliable direction share a delivery fence.

use super::*;
use crate::scenario::choice;
use hegel::{TestCase, generators as gs};

#[derive(Debug, Clone, Copy)]
struct Conditions {
    seed: u64,
    period: u64,
    path: u64,
    jitter: u64,
    speed: usize,
    heal: u64,
    snapshot: [u64; 4],
}

#[derive(Clone)]
enum Transit {
    Reliable(usize, usize, Vec<u8>),
    Gameplay(Packet),
}

struct Clock {
    settings: Conditions,
    arrivals: BTreeMap<u64, Vec<Transit>>,
    writers: [[usize; 4]; 4],
    fence: [[u64; 4]; 4],
    fault_sequences: [[u64; 4]; 4],
    first_send: [Option<(u32, u64)>; 4],
    due: [u64; 4],
    drops: u32,
    duplicates: u32,
    blocked: u32,
    frozen: u32,
    stalls: [Vec<u64>; 4],
    // Stall timestamps at which each incumbent needed the fourth stream.
    waiting_for_fourth: [Vec<u64>; 3],
}

impl Clock {
    fn new(settings: Conditions) -> Self {
        Self {
            settings,
            arrivals: BTreeMap::new(),
            writers: [[0; 4]; 4],
            fence: [[0; 4]; 4],
            fault_sequences: [[0; 4]; 4],
            first_send: [None; 4],
            due: [0; 4],
            drops: 0,
            duplicates: 0,
            blocked: 0,
            frozen: 0,
            stalls: Default::default(),
            waiting_for_fourth: Default::default(),
        }
    }

    fn send(&mut self, now: u64, i: usize, j: usize, transit: Transit) {
        let s = self.settings;
        let link = choice(s.seed, (4 * i + j) as u64);
        // Paired games must see the same path at the same millisecond, even
        // when one of them has sent extra control messages on this link.
        let mut at = now + s.path + choice(link, now) % (s.jitter + 1);

        // Only generated impairments vary within a burst of same-time sends.
        let fault = now < s.heal;
        let roll = if fault {
            self.fault_sequences[i][j] += 1;
            choice(link, self.fault_sequences[i][j])
        } else {
            0
        };
        match &transit {
            Transit::Gameplay(packet) => {
                if let Some(run) = packet.own() {
                    self.first_send[i].get_or_insert((run.range.start, now));
                }
                if fault && (roll % 100 < 14 || (now + link % 397) % 397 < 46) {
                    self.drops += 1;
                    return;
                }
                if fault && roll.is_multiple_of(9) {
                    self.arrivals
                        .entry(at + 1 + (roll >> 22) % 155)
                        .or_default()
                        .push(transit.clone());
                    self.duplicates += 1;
                }
                if fault {
                    at += (roll >> 27) % 57;
                }
            }
            Transit::Reliable(..) => {
                if fault && roll.is_multiple_of(31) {
                    at += 115 + (roll >> 16) % 95;
                }
                self.writers[i][j] += 1;
                at = at.max(self.fence[i][j]);
                self.fence[i][j] = at;
            }
        }
        self.arrivals.entry(at).or_default().push(transit);
    }

    fn deliver(&mut self, lab: &mut Lab) {
        for transit in self.arrivals.remove(&lab.now).unwrap_or_default() {
            match transit {
                Transit::Reliable(i, j, bytes) => {
                    self.writers[i][j] -= 1;
                    if lab.nodes[i].connected && lab.nodes[j].connected {
                        lab.control(i, j, &bytes);
                    }
                }
                Transit::Gameplay(p) => {
                    if lab.nodes[p.to].connected {
                        lab.deliver(&p);
                    }
                }
            }
        }
    }

    fn workers(&mut self, lab: &mut Lab) {
        let s = self.settings;
        for i in 0..lab.nodes.len() {
            if !lab.nodes[i].connected || lab.now < self.due[i] {
                continue;
            }
            self.due[i] = lab.now + s.period;
            if lab.now < s.snapshot[i] {
                continue;
            }
            let roll = choice(s.seed ^ i as u64, lab.now);
            if lab.now < s.heal && roll.is_multiple_of(13) {
                self.due[i] += (roll >> 17) % 85;
                self.frozen += 1;
                continue;
            }
            let before = lab.nodes[i].game.as_ref().map(Game::tip);
            lab.work(i, s.speed);
            if let Some(t) = before
                && lab.nodes[i].game().tip() == t
            {
                self.stalls[i].push(lab.now);
                if i < 3 && lab.nodes[i].game().rollback.waiting_for_input(IDS[3]) {
                    self.waiting_for_fourth[i].push(lab.now);
                }
            }
        }
    }

    fn network(&mut self, lab: &mut Lab) {
        for i in 0..lab.nodes.len() {
            if !lab.nodes[i].connected {
                continue;
            }
            lab.nodes[i]
                .net
                .handle_timeout(Duration::from_millis(lab.now));
            lab.check(i);
            for j in 0..lab.nodes.len() {
                if (i == 0) == (j == 0) || !lab.nodes[j].connected {
                    continue;
                }
                let capacity = if lab.now < self.settings.heal { 8 } else { 128 };
                while self.writers[i][j] < capacity {
                    let Some(bytes) = lab.pop(i, j) else { break };
                    self.send(lab.now, i, j, Transit::Reliable(i, j, bytes));
                }
                if self.writers[i][j] == capacity {
                    self.blocked += 1;
                }
            }
            for p in lab.packets(i) {
                self.send(lab.now, i, p.to, Transit::Gameplay(p));
            }
        }
    }

    fn until(&mut self, lab: &mut Lab, stop: u64) {
        while lab.now < stop {
            if choice(self.settings.seed, lab.now) & 1 == 0 {
                self.workers(lab);
                self.deliver(lab);
            } else {
                self.deliver(lab);
                self.workers(lab);
            }
            self.network(lab);
            let mut next = stop;
            if let Some((&at, _)) = self.arrivals.first_key_value() {
                next = next.min(at);
            }
            for (i, n) in lab.nodes.iter().enumerate().filter(|(_, n)| n.connected) {
                next = next.min(self.due[i]);
                if let Some(deadline) = n.net.next_timeout() {
                    next = next.min((deadline.as_millis() as u64).max(lab.now + 1));
                }
            }
            assert!(next > lab.now);
            lab.now = next;
        }
    }
}

#[test]
fn compare_every_continuing_clock_with_steady_play() {
    compare_clocks(
        true,
        &[
            (33, 20, 3, 0, 4, 2),
            (17, 40, 6, 8, 3, 3),
            (10, 50, 7, 8, 4, 6),
            (17, 8, 0, 0, 0, 4),
        ],
    );
}

#[test]
fn two_hop_lockstep_pays_for_startup_not_admission() {
    compare_clocks(false, &[(33, 20, 3, 0, 4, 2)]);
}

// All arms see the same old links, phases and jitter. Also start all four
// workers at tick zero to measure the cost of an extra ordinary route.
fn compare_clocks(direct: bool, cases: &[(u64, u64, u64, u32, u32, usize)]) {
    for &(period, path, jitter, prediction, delay, speed) in cases {
        let start = period * 40;
        let s = Conditions {
            seed: 42,
            period,
            path,
            jitter,
            speed,
            heal: 0,
            snapshot: [0, 0, 0, start + period * 12],
        };
        let mut settings = Scenario::fixed(4, prediction);
        settings.shortcuts = [[direct; 4]; 4];
        settings.interval = 4;
        for player in &mut settings.players {
            player.delay = delay;
        }

        let mut baseline = Lab::new(3, settings.clone(), LIMITS);
        let mut full = Lab::new(4, settings.clone(), LIMITS);
        let mut joining = Lab::new(3, settings, LIMITS);
        let mut steady = Clock::new(s);
        let mut mesh = Clock::new(Conditions {
            snapshot: [0; 4],
            ..s
        });
        let mut live = Clock::new(s);

        live.until(&mut joining, start);
        let one_way = (path + jitter).div_ceil(period) as u8;
        // Allow two RTTs for the path proof and two more to drain the
        // remaining history. The readiness cap allows a slow transfer.
        let lead = 8 * one_way + 8;
        joining.offer(
            3,
            Admission {
                lead,
                prefix: delay as u8,
                max_lag: 64,
            },
        );
        let stop = period * 260;
        for (lab, clock) in [
            (&mut baseline, &mut steady),
            (&mut full, &mut mesh),
            (&mut joining, &mut live),
        ] {
            clock.until(lab, stop);
        }

        let (first, sent) = live.first_send[3].unwrap();
        assert_eq!(first, joining.h.players[3].first());
        let (host, learner) = joining.nodes[3].commitment.unwrap();
        assert!(joining.nodes[3].game().sampled > 40);
        eprintln!(
            "{period}ms: baseline/steady full/join stalls {:?}/{:?}/{:?}",
            &steady.stalls[..3],
            &mesh.stalls[..3],
            &live.stalls[..3]
        );
        let mut slowest = u32::MAX;
        for i in 0..3 {
            let before = baseline.nodes[i].game().tip();
            let after = joining.nodes[i].game().tip();
            let ordinary = full.nodes[i].game().tip();
            slowest = slowest.min(after);
            assert_eq!(before, ordinary);
            assert_eq!(after, before, "avoidable pause for worker {i}, {s:?}");
            assert_eq!(live.stalls[i], steady.stalls[i]);
            assert_eq!(mesh.stalls[i], steady.stalls[i]);
            if prediction > 0 {
                assert_eq!(after, 260);
            } else if !direct && i != 0 {
                // Each one-way leg fits one period, but both need two.
                // The three arms pay exactly those two opening attempts.
                assert_eq!(steady.stalls[i], [0, period]);
                assert_eq!(after, 258);
            } else if delay > 0 {
                // A direct opening fill must arrive by the second attempt.
                assert_eq!(steady.stalls[i], [0]);
                assert_eq!(after, 259);
            } else {
                assert_eq!(after, 130);
                assert_eq!(
                    steady.stalls[i],
                    (0..130).map(|n| 2 * n * period).collect::<Vec<_>>()
                );
            }
        }
        eprintln!(
            "period {period}ms path {path}+0..{jitter}ms prediction {prediction} delay {delay} replay x{speed} lead {lead} completed {host}/{learner} first {first} at {sent}ms: slowest continuing tip {slowest}/260"
        );
        joining.verify(slowest - 20);
    }
}

#[test]
fn completed_lag_changes_the_cost_of_entry() {
    // Give replay a forty-period backlog. With only six ticks of lead,
    // a worker running twice as fast may not close the gap before entry.
    let path = Conditions {
        seed: 42,
        period: 17,
        path: 8,
        jitter: 2,
        speed: 2,
        heal: 0,
        snapshot: [0; 4],
    };
    let stop = 260 * path.period;
    let mut settings = Scenario::fixed(4, 0);
    settings.interval = 4;
    for p in &mut settings.players {
        p.delay = 2;
    }

    let mut steady = Clock::new(path);
    let mut baseline = Lab::new(3, settings.clone(), LIMITS);
    steady.until(&mut baseline, stop);
    let mut mesh = Clock::new(path);
    let mut full = Lab::new(4, settings.clone(), LIMITS);
    mesh.until(&mut full, stop);
    for i in 0..3 {
        assert_eq!(steady.stalls[i], [0]);
        assert_eq!(mesh.stalls[i], steady.stalls[i]);
        assert_eq!(baseline.nodes[i].game().tip(), 259);
        assert_eq!(full.nodes[i].game().tip(), 259);
    }

    for max_lag in [64, 6] {
        let mut lab = Lab::new(3, settings.clone(), LIMITS);
        let mut clock = Clock::new(Conditions {
            snapshot: [0, 0, 0, 80 * path.period],
            ..path
        });
        clock.until(&mut lab, 40 * path.period);
        lab.offer(
            3,
            Admission {
                lead: 6,
                prefix: 2,
                max_lag,
            },
        );
        clock.until(&mut lab, stop);

        let (host, learner) = lab.nodes[3].commitment.unwrap();
        let lag = host - learner;
        let (first, sent) = clock.first_send[3].unwrap();
        assert_eq!(first, lab.h.players[3].first());
        assert!(lab.h.players[3].input(first).shot.is_some());
        assert_eq!(lab.evidence.resets, 0);

        let extra = clock.stalls[0]
            .strip_prefix(steady.stalls[0].as_slice())
            .expect("same startup stalls as steady play");
        eprintln!(
            "cap {max_lag}: completed {host}/{learner}, lag {lag}, first {first} at {sent}ms, extra incumbent stalls {extra:?}"
        );
        if max_lag == 64 {
            assert_eq!(lag, 20);
            // Startup consumes one attempt. All attempts to run input F
            // through the instant of its send still lack the real input.
            let due = (u64::from(first) + 1) * path.period;
            assert_eq!(
                extra,
                (due..=sent)
                    .step_by(path.period as usize)
                    .collect::<Vec<_>>()
            );
            assert_eq!(extra.len(), 6);
        } else {
            assert_eq!(lag, 4);
            assert!(extra.is_empty());
        }

        for i in 0..3 {
            assert_eq!(clock.stalls[i], clock.stalls[0]);
            assert_eq!(clock.waiting_for_fourth[i], extra);
            assert_eq!(
                lab.nodes[i].game().tip() + extra.len() as u32,
                baseline.nodes[i].game().tip()
            );
        }
        lab.verify(first + 96);
    }
}

#[hegel::test]
fn admission_amid_changing_routes(tc: TestCase) {
    let seed = tc.draw_named("link seed", gs::integers::<u64>());
    let period = tc.draw_named("tick ms", gs::integers::<u64>().min_value(10).max_value(33));
    let path = tc.draw_named(
        "one way ms",
        gs::integers::<u64>().min_value(1).max_value(36),
    );
    let start = period * 16;
    let heal = start
        + tc.draw_named(
            "fault ms",
            gs::integers::<u64>().min_value(700).max_value(1800),
        );
    let mut settings = Scenario::seeded(seed, 4);
    settings.interval = tc.draw_named("checksum interval", gs::integers::<u32>().max_value(9));
    for (i, row) in settings.shortcuts.iter_mut().enumerate().skip(1) {
        for (j, enabled) in row.iter_mut().enumerate().skip(1) {
            if i != j {
                *enabled = tc.draw_named("one-way shortcut", gs::booleans());
            }
        }
    }
    let mut snapshot = [0; 4];
    let mut policy = [POLICY; 4];
    for (i, p) in settings.players.iter_mut().enumerate() {
        p.prediction = tc.draw_named("prediction", gs::integers::<u32>().max_value(20));
        p.delay = tc.draw_named("delay", gs::integers::<u32>().max_value(24));
        if i >= 2 {
            snapshot[i] =
                start + tc.draw_named("snapshot transfer ms", gs::integers::<u64>().max_value(900));
            policy[i].lead = tc.draw_named("announcement lead", gs::integers::<u8>().max_value(60));
            policy[i].prefix =
                tc.draw_named("guaranteed delay", gs::integers::<u8>().max_value(24));
            policy[i].max_lag = 80;
        }
    }
    let conditions = Conditions {
        seed,
        period,
        path,
        jitter: tc.draw_named("jitter ms", gs::integers::<u64>().max_value(12)),
        speed: tc.draw_named(
            "replay speed",
            gs::integers::<usize>().min_value(2).max_value(10),
        ),
        heal,
        snapshot,
    };

    let mut clock = Clock::new(conditions);
    let mut lab = Lab::new(2, settings, LIMITS);
    clock.until(&mut lab, start);
    lab.offer(2, policy[2]);
    clock.until(
        &mut lab,
        start + tc.draw_named("registration gap", gs::integers::<u64>().max_value(250)),
    );
    lab.offer(3, policy[3]);
    if tc.draw_named("lose initial guest", gs::booleans()) {
        let at = tc.draw_named(
            "link failure",
            gs::integers::<u64>().min_value(lab.now).max_value(heal),
        );
        clock.until(&mut lab, at);
        if lab.nodes[2..].iter().any(|n| n.game.is_none()) {
            tc.event("lost guest during transfer");
        }
        lab.lose(1);
    }

    // A deliberately slow offer may join after the fault interval. Also
    // require 96 confirmed ticks beyond its first transmitted input.
    clock.until(&mut lab, heal);
    let high = lab
        .nodes
        .iter()
        .filter_map(|n| n.game.as_ref().map(Game::tip))
        .max()
        .unwrap();
    let mut goal = high + 96;
    for _ in 0..120 {
        let stop = lab.now + period * 16;
        clock.until(&mut lab, stop);
        if lab.h.players[2..].iter().all(|p| p.start.is_some()) {
            for p in &lab.h.players[2..] {
                goal = goal.max(p.first() + 96);
            }
            if lab
                .nodes
                .iter()
                .all(|n| !n.connected || n.game().confirmed >= goal + 16)
            {
                break;
            }
        }
    }
    assert_eq!(
        lab.evidence.admissions.len(),
        2,
        "{conditions:?} {:?}",
        lab.evidence
    );
    assert_eq!(lab.evidence.cancellations, 0);
    assert!(lab.h.players[2..].iter().all(|p| p.start.is_some()));
    lab.verify(goal);
    for (label, reached) in [
        (
            "history before restore",
            lab.evidence.history_before_restore > 0,
        ),
        ("overlapping replay", lab.evidence.concurrent_replay),
        (
            "later registration won first",
            lab.evidence.admissions[0] == 3,
        ),
        (
            "earlier registration won first",
            lab.evidence.admissions[0] == 2,
        ),
        ("round replaced", lab.evidence.resets > 0),
        ("run before setup", lab.evidence.before_setup > 0),
        ("future source echo", lab.evidence.future_echoes > 0),
        (
            "marker before reliable notice",
            lab.evidence.marker_before_won > 0,
        ),
        ("repair delivered", !lab.evidence.repairs.is_empty()),
        ("blocked writer", clock.blocked > 0),
        ("delayed simulation", clock.frozen > 0),
        (
            "loss and duplication",
            clock.drops > 0 && clock.duplicates > 0,
        ),
        (
            "new participant skipped",
            lab.nodes[2..].iter().any(|n| n.game().skipped > 0),
        ),
    ] {
        if reached {
            tc.event(label);
        }
    }
    let slowest = lab
        .members()
        .into_iter()
        .map(|i| lab.nodes[i].game().confirmed)
        .min()
        .unwrap();
    tc.event_value("confirmed after healing", (slowest - high).into());
}

#[test]
fn prediction_during_a_join_with_and_without_shortcuts() {
    // Same clock and incumbent paths in all three arms. Guest traffic in
    // the star pays two hops; an optional path never substitutes for either.
    for direct in [false, true] {
        let mut settings = Scenario::fixed(4, 8);
        settings.shortcuts = [[direct; 4]; 4];
        settings.interval = 4;
        for p in &mut settings.players {
            p.delay = 3;
        }
        let conditions = Conditions {
            seed: 42,
            period: 17,
            path: 40,
            jitter: 5,
            heal: 0,
            speed: 3,
            snapshot: [0; 4],
        };
        let start = conditions.period * 40;
        let stop = conditions.period * 260;
        let mut joining = Lab::new(3, settings.clone(), LIMITS);
        let mut live = Clock::new(Conditions {
            snapshot: [0, 0, 0, start + 12 * conditions.period],
            ..conditions
        });
        live.until(&mut joining, start);
        joining.offer(
            3,
            Admission {
                lead: 24,
                prefix: 3,
                max_lag: 32,
            },
        );
        live.until(&mut joining, stop);
        let (first, sent) = live.first_send[3].unwrap();
        assert_eq!(first, joining.h.players[3].first());
        let (host, learner) = joining.nodes[3].commitment.unwrap();
        eprintln!(
            "shortcuts {direct}: completed {host}/{learner}, first {first} at {sent}ms, stalls {:?}",
            &live.stalls[..3]
        );
        for count in [3, 4] {
            let mut baseline = Lab::new(count, settings.clone(), LIMITS);
            let mut clock = Clock::new(conditions);
            clock.until(&mut baseline, stop);
            for i in 0..3 {
                assert_eq!(live.stalls[i], clock.stalls[i]);
                assert_eq!(
                    joining.nodes[i].game().tip(),
                    baseline.nodes[i].game().tip()
                );
                assert_eq!(joining.nodes[i].game().tip(), 260);
            }
            baseline.verify(240);
        }
        joining.verify(240.max(first + 96));
    }
}
