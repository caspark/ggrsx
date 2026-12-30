use super::*;

mod boundaries;
mod qualification;
mod recovery;

#[test]
fn two_preparations_and_a_future_source() {
    let mut lab = Lab::fixed(2, 8);
    lab.turns(14);
    let c = lab.offer(3, Admission { lead: 65, ..POLICY });
    let d = lab.offer(2, POLICY);
    lab.await_commit(c);
    lab.await_commit(d);
    assert!(lab.nodes[0].game().tip() < lab.h.players[c].start.unwrap());
    assert!(lab.evidence.future_echoes > 0);
    lab.recover();
}

#[test]
fn zero_record_stop_and_marker_cross_in_both_orders() {
    for prefix in [0, 2] {
        for marker_first in [false, true] {
            let mut lab = Lab::fixed(2, 8);
            lab.turns(11);
            let c = lab.offer(
                2,
                Admission {
                    lead: 1,
                    prefix,
                    ..POLICY
                },
            );
            lab.await_commit(c);
            lab.lose(c);
            lab.work(0, 1);
            let packets = lab.packets(0);
            assert!(lab.h.players[c].marker.is_some());
            if marker_first {
                for p in &packets {
                    lab.deliver(p);
                }
                for _ in 0..4 {
                    lab.work(1, 1);
                }
                assert!(lab.nodes[1].game().tip() > lab.h.players[c].start.unwrap());
            }

            let corrections = lab.nodes[1].game().corrections;
            lab.flush(0, 1);
            lab.flush(1, 0);
            lab.flush(0, 1);
            assert_eq!(lab.evidence.zero_stops, 1);
            assert_eq!(lab.recovery[&c].received, 0);
            if !marker_first {
                for p in &packets {
                    lab.deliver(p);
                }
            }
            lab.recover();
            let p = &lab.h.players[c];
            assert_eq!(p.end, Some(p.first()));
            if marker_first && prefix == 0 {
                assert!(lab.nodes[1].game().corrections > corrections);
            }
        }
    }
}

#[test]
fn a_restored_lockstep_learner_keeps_its_verified_replay_window() {
    let mut settings = Scenario::fixed(4, 0);
    settings.interval = 5;
    settings.players[3].replay = 6;
    settings.players[3].verify = true;
    let mut lab = Lab::new(2, settings, LIMITS);
    lab.turns(16);
    let c = lab.offer(3, POLICY);
    assert!(!lab.nodes[c].pin.0.is_multiple_of(5));
    lab.await_commit(c);
    lab.turns(42);

    let cutoff = lab.h.players[0].assigned;
    let stalls = lab.nodes[c].game().stalls;
    for _ in 0..12 {
        lab.work(c, 1);
    }
    let learner = lab.nodes[c].game();
    assert_eq!(learner.tip(), cutoff);
    assert!(learner.stalls > stalls && learner.replayed > 0);
    assert_eq!(learner.confirmed + 6, cutoff);
    lab.recover();
    let learner = lab.nodes[c].game();
    assert_eq!(learner.confirmed + 6, learner.tip());
}

#[test]
fn a_positive_prefix_never_seeds_the_first_transmitted_delta() {
    let neutral = Controls::default();
    assert!(
        postcard::to_allocvec(&neutral)
            .unwrap()
            .iter()
            .any(|&b| b != 0)
    );
    for delay in [2, 5] {
        let mut settings = Scenario::fixed(4, 8);
        settings.players[2].delay = delay;
        let mut lab = Lab::new(2, settings, LIMITS);
        lab.turns(16);
        let c = lab.offer(2, POLICY);
        lab.await_commit(c);
        lab.turns(16);
        let p = &lab.h.players[c];
        let first = p.first();
        let shot = p.start.unwrap() + delay;
        assert_eq!(p.input(first) == &neutral, delay > 2);
        assert!(p.input(shot).shot.is_some());
        // Both receivers need real records after the implicit defaults.
        for n in &lab.nodes[..2] {
            assert!(n.incoming[&c].accepted > shot);
        }
        lab.recover();
    }
}
