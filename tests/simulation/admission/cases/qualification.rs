use super::recovery::begin_trial;
use super::*;

#[test]
fn an_upload_can_outdate_a_future_echo_before_commitment() {
    for hold_upload in [false, true] {
        future_echo(hold_upload);
    }
}

fn future_echo(hold_upload: bool) {
    let mut lab = Lab::fixed(1, 8);
    lab.turns(12);
    let c = lab.offer(
        2,
        Admission {
            lead: 5,
            prefix: 0,
            ..POLICY
        },
    );
    lab.await_commit(c);
    lab.turns(1);
    let first = lab.h.players[c].first();
    let d = lab.offer(3, POLICY);
    lab.work(0, 1);
    let number = begin_trial(&mut lab, d);
    let burst = lab.packets(0);
    let probe = burst.iter().find(|p| p.probe == Some(number)).unwrap();
    for p in &burst {
        lab.deliver(p);
    }
    let evidence = lab.packets(d);
    assert!(evidence.iter().any(|p| p.ack(0).is_some()));
    let replies = lab.packets(c);
    let future = replies
        .iter()
        .find(|p| p.echo == Some((number, true)))
        .unwrap();
    for p in &replies {
        lab.deliver(p);
    }
    assert!(lab.rounds[&number].future.contains(&c));
    assert!(!lab.nodes[d].committed);

    // Hold Dana's receipt until Charlie assigns his first real input.
    // Alice will learn this either by upload or by a second echo.
    let mut withheld = None;
    for _ in 0..14 {
        lab.work(0, 1);
        for p in lab.packets(0) {
            if p.to == c {
                lab.deliver(&p);
            }
        }
        lab.work(c, 4);
        for p in lab.packets(c) {
            if hold_upload && p.carries(first) {
                withheld = Some(p);
            } else {
                lab.deliver(&p);
            }
        }
        if lab.h.players[c].assigned > first {
            break;
        }
    }
    if hold_upload {
        // A delayed duplicate of the first echo cannot override the second,
        // even though Alice's own input prefix is still empty.
        assert!(lab.deliver(probe));
        let started = lab
            .packets(c)
            .into_iter()
            .find(|p| p.echo == Some((number, false)))
            .unwrap();
        assert!(lab.deliver(&started));
        assert!(lab.deliver(future));
        assert_eq!(
            lab.nodes[0]
                .net
                .network_stats(IDS[2])
                .unwrap()
                .received_until,
            Tick(first)
        );
    } else {
        assert_eq!(lab.nodes[0].incoming[&c].accepted, first + 1);
    }
    for p in evidence {
        lab.deliver(&p);
    }
    let round = &lab.rounds[&number];
    assert_eq!(round.future.contains(&c), !hold_upload);
    assert!(!round.receipts.contains_key(&c));
    assert!(round.receipts[&0] > round.cut);
    lab.flush(0, d);
    assert!(!lab.nodes[d].committed);
    if hold_upload {
        assert!(lab.deliver(&withheld.unwrap()));
    }
    lab.drain();
    assert!(lab.nodes[d].committed);
    assert!(lab.rounds[&number].receipts[&c] > first);
    lab.recover();
}

#[test]
fn the_authority_receipt_must_cover_the_previous_decision() {
    for retired in [false, true] {
        prior_decision(retired);
    }
}

fn prior_decision(retired: bool) {
    let mut settings = Scenario::fixed(4, 8);
    settings.players[0].delay = 12;
    settings.interval = 3;
    let mut lab = Lab::new(1, settings, LIMITS);
    lab.turns(12);
    let c = lab.offer(2, POLICY);
    lab.await_commit(c);
    lab.turns(1);
    let marker = lab.h.players[c].marker.unwrap();
    if retired {
        lab.lose(c);
    }
    let d = lab.offer(3, POLICY);
    let number = begin_trial(&mut lab, d);

    // Dana can acknowledge some of Alice's stream above the grant, but
    // not the later decision that establishes Charlie's future origin.
    let mut missing = vec![];
    for p in lab.packets(0) {
        if p.to == d && p.own().is_some_and(|r| r.range.end > marker) {
            missing.push(p);
        } else {
            lab.deliver(&p);
        }
    }
    assert!(missing.iter().any(|p| p.carries(marker)));
    for i in [c, d] {
        if lab.nodes[i].connected {
            for p in lab.packets(i) {
                lab.deliver(&p);
            }
        }
    }
    let round = &lab.rounds[&number];
    if retired {
        assert!(lab.nodes[d].end_receipts.contains(&c));
        assert!(lab.h.players[c].end.unwrap() >= round.cut);
    } else {
        assert!(round.future.contains(&c));
    }
    assert!(round.ready && round.receipts[&0] > round.cut && round.receipts[&0] <= marker);
    lab.flush(0, d);
    assert!(!lab.nodes[d].committed);
    for p in missing {
        lab.deliver(&p);
    }
    lab.drain();
    assert!(lab.rounds[&number].receipts[&0] > marker);
    assert!(lab.nodes[d].committed);
    lab.recover();
}

#[test]
fn the_marker_and_first_relay_share_one_physical_delivery() {
    for target in [64, 1200] {
        for marker_first in [false, true] {
            for delay_notice in [false, true] {
                joint_delivery(target, marker_first, delay_notice);
            }
        }
    }
}

fn joint_delivery(target: usize, marker_first: bool, delay_notice: bool) {
    let mut settings = Scenario::fixed(4, 8);
    settings.interval = 3;
    settings.target = target;
    settings.shortcuts = [[false; 4]; 4];
    let mut lab = Lab::new(2, settings, LIMITS);
    lab.turns(10);
    let c = lab.offer(
        2,
        Admission {
            lead: 0,
            prefix: 0,
            ..POLICY
        },
    );
    let notice = if delay_notice {
        let mut held = None;
        for _ in 0..20 {
            for i in 0..=c {
                lab.work(i, 6);
            }
            held = lab.pump(Some(1));
            if held.is_some() {
                break;
            }
        }
        // Leave Bob's FIFO blocked at Won, including anything behind it.
        lab.flush(0, c);
        Some(held.unwrap())
    } else {
        lab.await_commit(c);
        None
    };
    assert!(lab.nodes[c].committed);
    lab.work(0, 1);
    let marker = lab.h.players[c].marker.unwrap();
    let initial = lab.packets(0);
    assert!(initial.iter().any(|p| p.to == 1 && p.carries(marker)));
    for p in initial.iter().filter(|p| p.to == c) {
        lab.deliver(p);
    }
    for _ in 0..5 {
        lab.work(c, 6);
        if lab.nodes[c].game().sampled > 0 {
            break;
        }
    }
    assert_eq!(lab.nodes[c].game().sampled, 1);
    let shot = lab.h.players[c].input(marker).shot.unwrap();
    let upload = lab
        .packets(c)
        .into_iter()
        .find(|p| p.to == 0 && p.carries(marker))
        .unwrap();
    assert!(lab.deliver(&upload));

    // Draining the eager relay changes the order of the next round-robin
    // pass without rewriting any bytes. Bob must reject this standalone
    // copy even when he already has Won: he still lacks the marker.
    if marker_first {
        let early = lab
            .packets(0)
            .into_iter()
            .find(|p| p.to == 1 && p.runs.iter().any(|r| r.source == c))
            .unwrap();
        assert!(!early.carries(marker));
        assert!(!lab.deliver(&early));
    }
    assert!(!lab.nodes[1].incoming.contains_key(&c));
    assert_eq!(lab.evidence.won.contains(&(1, c)), !delay_notice);
    lab.now += 101;
    lab.nodes[0]
        .net
        .handle_timeout(Duration::from_millis(lab.now));
    let retry = lab
        .packets(0)
        .into_iter()
        .find(|p| {
            p.to == 1
                && p.carries(marker)
                && p.runs
                    .iter()
                    .any(|r| r.source == c && r.range.contains(&marker))
        })
        .unwrap();
    assert_eq!(retry.runs[0].source == 0, marker_first);
    assert!(lab.deliver(&retry));
    assert_eq!(lab.nodes[1].incoming[&c].accepted, marker + 1);
    let count = lab.nodes[1].inbox.len();
    assert!(lab.deliver(&retry));
    assert_eq!(lab.nodes[1].inbox.len(), count);
    if let Some(won) = notice {
        lab.control(0, 1, &won);
    }
    lab.recover();
    assert!(lab.nodes[1].game().effects.contains(&(IDS[2], shot)));
}
