use super::*;

#[test]
fn a_matching_game_input_still_needs_a_marker_correction() {
    let mut lab = Lab::fixed(2, 8);
    lab.turns(14);
    let c = lab.offer(2, POLICY);
    lab.await_commit(c);
    let t = lab.h.players[0].assigned;
    let script = &mut lab.h.players[0].script;
    let last = &script.inputs[t as usize - 1];
    script.samples[t as usize].controls = Controls {
        number: last.number + 1,
        held: last.held,
        shot: None,
    };
    script.plan();

    lab.work(1, 1);
    assert_eq!(lab.nodes[1].game().tip(), t + 1);
    let corrections = lab.nodes[1].game().corrections;
    lab.work(0, 1);
    assert_eq!(lab.h.players[c].marker, Some(t));
    assert!(lab.h.players[c].start.unwrap() > t + 1);
    lab.drain();
    lab.work(1, 1);
    assert_eq!(lab.nodes[1].game().corrections, corrections + 1);
    lab.recover();
}

#[test]
fn a_disposable_trial_cannot_extend_a_departure() {
    let mut lab = Lab::fixed(2, 8);
    lab.turns(14);
    let c = lab.offer(2, POLICY);
    lab.flush(0, c);
    lab.work(c, 1);
    lab.flush(c, 0);
    lab.flush(0, c);
    lab.flush(0, 1);
    let shot = lab.h.players[1].assigned;
    lab.work(1, 1);
    let packet = lab
        .packets(1)
        .into_iter()
        .find(|p| p.to == c && p.range.contains(&shot))
        .unwrap();
    assert!(lab.deliver(&packet));
    assert_eq!(lab.nodes[0].net.route(IDS[2]), Some(Route::Preparing));
    lab.lose(1);
    assert_eq!(lab.h.players[1].end, Some(shot));
    lab.drain();
    assert!(lab.evidence.resets > 0);
    lab.recover();
    assert!(lab.nodes[c].notices.is_empty());
}

#[test]
fn only_the_learner_can_supply_a_shot_before_its_notice() {
    let mut lab = Lab::fixed(2, 8);
    lab.turns(12);
    let c = lab.offer(2, POLICY);
    let won = lab.before_notice(c);
    let shot = lab.h.players[1].assigned;
    let before = lab.nodes[0]
        .net
        .network_stats(IDS[1])
        .unwrap()
        .received_until;
    assert_eq!(before, Tick(shot));
    lab.work(1, 1);
    let mut unique = false;
    for p in lab.packets(1) {
        if p.to == c && p.range.contains(&shot) {
            assert!(p.round.is_some());
            assert!(lab.deliver(&p));
            unique = true;
        }
    }
    assert!(unique);
    assert_eq!(lab.nodes[c].net.route(IDS[1]), Some(Route::Preparing));
    assert!(!lab.evidence.won.contains(&(c, c)));
    assert_eq!(
        lab.nodes[0]
            .net
            .network_stats(IDS[1])
            .unwrap()
            .received_until,
        before
    );
    lab.lose(1);
    assert_eq!(lab.recovery[&1].waiting, BTreeSet::from([c]));
    lab.control(0, c, &won);
    assert_eq!(lab.nodes[c].incoming[&1].accepted, shot + 1);
    lab.flush(0, c);
    lab.flush(c, 0);
    assert!(lab.evidence.repairs.contains(&(c, 0, 1, shot)));
    assert_eq!(lab.h.players[1].end, Some(shot + 1));
    assert_eq!(lab.h.players[c].marker, None);
    lab.recover();
}

#[test]
fn a_held_trial_successor_also_counts_for_recovery() {
    let mut lab = Lab::fixed(2, 8);
    lab.turns(10);
    let c = lab.offer(2, POLICY);
    let won = lab.before_notice(c);
    let first = lab.h.players[1].assigned;
    for _ in 0..7 {
        lab.work(1, 1);
    }
    let packets: Vec<_> = lab
        .packets(1)
        .into_iter()
        .filter(|p| p.to == c && p.tag == 0)
        .collect();
    assert!(packets.len() > 1 && packets.iter().all(|p| p.round.is_some()));
    for p in packets[1..].iter().rev() {
        assert!(!lab.deliver(p));
    }
    assert!(lab.deliver(&packets[0]));
    lab.lose(1);
    lab.control(0, c, &won);
    assert_eq!(lab.nodes[c].incoming[&1].accepted, first + 7);
    lab.flush(0, c);
    lab.flush(c, 0);
    assert_eq!(lab.h.players[1].end, Some(first + 7));
    for n in first..first + 7 {
        assert!(lab.evidence.repairs.contains(&(c, 0, 1, n)));
    }
    lab.recover();
}

#[test]
fn first_record_and_repair_can_beat_the_announcement() {
    let mut lab = Lab::fixed(2, 8);
    lab.turns(10);
    let c = lab.offer(
        2,
        Admission {
            lead: 0,
            prefix: 0,
            ..POLICY
        },
    );
    let won = lab.before_notice(c);
    lab.flush(0, 1);
    lab.work(0, 1);
    let t = lab.h.players[c].marker.unwrap();
    let packets = lab.packets(0);
    for p in &packets {
        if p.to == c {
            lab.deliver(p);
        }
    }
    for _ in 0..5 {
        lab.work(c, 6);
        if lab.nodes[c].game().sampled > 0 {
            break;
        }
    }
    assert_eq!(lab.nodes[c].game().sampled, 1);
    lab.control(0, c, &won);
    assert_eq!(lab.evidence.marker_before_won, 1);
    let mut early = false;
    for p in lab.packets(c) {
        if p.range.contains(&t) {
            if p.to == 1 {
                assert!(!lab.deliver(&p));
                early = true;
            } else {
                assert!(lab.deliver(&p));
            }
        }
    }
    assert!(early);
    lab.lose(c);
    lab.flush(0, 1);
    lab.flush(1, 0);
    lab.flush(0, 1);
    assert!(lab.evidence.repairs.contains(&(0, 1, c, t)));
    lab.work(1, 1);
    assert!(lab.nodes[1].game().confirmed <= t);
    for p in &packets {
        if p.to == 1 {
            lab.deliver(p);
        }
    }
    lab.recover();
}

fn reject_old(lab: &mut Lab, p: &Packet) {
    let source = lab.h.players[p.from].id;
    let net = &mut lab.nodes[p.to].net;
    let stats = |s: NetworkStats| {
        (
            s.round_trip,
            s.tick_advantage,
            s.unacked_inputs,
            s.last_received,
            s.received_until,
            s.send_from,
            s.sent_until,
            s.acked_until,
        )
    };
    let before = net.network_stats(source).map(stats);
    assert!(!net.receive_datagram(Duration::from_millis(lab.now), source, &p.bytes));
    assert_eq!(net.network_stats(source).map(stats), before);
    assert!(net.drain_updates().next().is_none());
    assert!(net.pop_event().unwrap().is_none());
}

#[test]
fn old_local_controls_in_a_nonzero_snapshot_are_remote_history() {
    let mut settings = Scenario::fixed(4, 8);
    settings.players[1].delay = 12;
    settings.players[0].replay = 5;
    settings.players[0].verify = true;
    settings.interval = 2;
    let mut lab = Lab::new(3, settings, LIMITS);
    lab.turns(24);
    lab.work(0, 1);
    lab.work(1, 1);
    let mut outbound = lab
        .packets(0)
        .into_iter()
        .find(|p| p.to == 1 && p.tag == 0)
        .unwrap();
    let inbound = lab
        .packets(1)
        .into_iter()
        .find(|p| p.to == 0 && p.tag == 0)
        .unwrap();
    // Replaying old inputs can fail a later stream's tick checks even if
    // the generation check is broken. An older cumulative ACK would still
    // count as contact on the replacement link.
    assert!(lab.deliver(&outbound));
    assert!(lab.deliver(&inbound));
    let mut ack_to_returnee = lab
        .packets(0)
        .into_iter()
        .find(|p| p.to == 1 && p.tag == 1)
        .unwrap();
    let ack_to_host = lab
        .packets(1)
        .into_iter()
        .find(|p| p.to == 0 && p.tag == 1)
        .unwrap();
    lab.lose(1);
    let returning = lab.offer(
        1,
        Admission {
            lead: 0,
            prefix: 1,
            ..POLICY
        },
    );
    let s = lab.nodes[returning].pin.0;
    assert!(s > 0 && !lab.recovery[&1].waiting.is_empty());
    lab.await_commit(returning);
    let old = lab.h.players[1].end.unwrap();
    assert!(old > s && lab.h.players[0].assigned > old);
    lab.turns(26);
    let n = &lab.nodes[returning];
    assert_eq!(n.game().prior_self, old - s);
    assert!(lab.h.players[returning].start.unwrap() > old);
    outbound.to = returning;
    reject_old(&mut lab, &outbound);
    reject_old(&mut lab, &inbound);
    ack_to_returnee.to = returning;
    reject_old(&mut lab, &ack_to_returnee);
    reject_old(&mut lab, &ack_to_host);
    lab.recover();
}

#[test]
fn overlapping_stops_repair_only_accepted_prefixes_during_promotion() {
    let mut lab = Lab::fixed(3, 8);
    lab.turns(10);
    let d = lab.offer(3, POLICY);
    lab.await_commit(d);
    for i in [1, 2] {
        lab.work(i, 1);
        for p in lab.packets(i) {
            if p.to == d {
                lab.deliver(&p);
            }
        }
    }
    let tick = lab.h.players[1].assigned - 1;
    lab.lose(1);
    lab.lose(2);
    assert_eq!(lab.recovery[&1].waiting, BTreeSet::from([d]));
    lab.flush(0, d);
    lab.flush(d, 0);
    for i in [1, 2] {
        assert!(lab.evidence.repairs.contains(&(d, 0, i, tick)));
        assert_eq!(lab.h.players[i].end, Some(tick + 1));
    }
    lab.recover();
}

#[test]
fn obsolete_round_data_and_receipt_cannot_win_the_next_cut() {
    let mut lab = Lab::fixed(1, 8);
    lab.turns(12);
    let b = lab.offer(
        1,
        Admission {
            max_lag: 3,
            ..POLICY
        },
    );
    lab.flush(0, b);
    lab.work(b, 1);
    lab.flush(b, 0);
    lab.flush(0, b);
    lab.work(0, 1);
    // Withhold Ready, not the direct ACKs. Advance exactly far enough
    // that the last old packet starts on the replacement cut. Both copies
    // should otherwise be legal in the next round, including the receipt.
    for _ in 0..3 {
        for p in lab.packets(0) {
            lab.deliver(&p);
        }
        for p in lab.packets(b) {
            lab.deliver(&p);
        }
        lab.work(0, 1);
    }
    let ready = lab.pop(b, 0).unwrap();
    assert_eq!(ready[0], 20);
    let old = lab.packets(0).into_iter().find(|p| p.tag == 0).unwrap();
    assert!(lab.deliver(&old));
    let ack = lab.packets(b).into_iter().find(|p| p.tag == 1).unwrap();
    assert_eq!(ack.round, old.round);
    lab.flush(0, b);
    assert_eq!(lab.evidence.resets, 1);
    lab.control(b, 0, &ready);
    for _ in 0..3 {
        lab.flush(b, 0);
        lab.flush(0, b);
        lab.work(b, 6);
    }
    let current = lab.nodes[b].round.unwrap();
    assert!(current > old.round.unwrap());
    assert_eq!(old.range.start, lab.rounds[&current].cut);
    assert_eq!(old.range.end, ack.ack);
    assert!(lab.nodes[b].game().tip() > lab.nodes[b].pin.0);
    reject_old(&mut lab, &old);
    reject_old(&mut lab, &ack);
    lab.flush(b, 0);
    assert!(!lab.nodes[b].committed);
    for p in lab.packets(0) {
        if p.round == Some(current) {
            lab.deliver(&p);
        }
    }
    lab.flush(b, 0);
    assert!(lab.rounds[&current].ready);
    reject_old(&mut lab, &ack);
    lab.flush(0, b);
    assert!(!lab.nodes[b].committed);
    for p in lab.packets(b) {
        lab.deliver(&p);
    }
    lab.flush(0, b);
    assert!(lab.nodes[b].committed);
    lab.recover();
}

#[test]
fn a_seed_includes_an_activation_still_in_the_future() {
    let mut lab = Lab::fixed(1, 8);
    lab.turns(16);
    let c = lab.offer(2, Admission { lead: 35, ..POLICY });
    lab.await_commit(c);
    lab.turns(6);
    let b = lab.offer(1, POLICY);
    let s = lab.nodes[b].pin.0;
    assert!(lab.h.players[c].marker.unwrap() < s && s < lab.h.players[c].start.unwrap());
    lab.recover();
}

#[test]
fn a_return_replays_its_previous_join_and_absence() {
    let mut settings = Scenario::fixed(4, 8);
    settings.players[2].delay = 7;
    settings.players[0].replay = 9;
    settings.interval = 2;
    let mut lab = Lab::new(2, settings, LIMITS);
    lab.turns(16);
    let previous = lab.offer(
        2,
        Admission {
            lead: 1,
            prefix: 1,
            ..POLICY
        },
    );
    lab.await_commit(previous);
    lab.turns(5);
    let old = &lab.h.players[previous];
    let marker = old.marker.unwrap();
    let start = old.start.unwrap();
    let end = old.assigned;
    assert!(old.input(end - 1).shot.is_some());
    lab.lose(previous);
    let returning = lab.offer(
        2,
        Admission {
            lead: 0,
            prefix: 0,
            ..POLICY
        },
    );
    assert!(lab.nodes[returning].pin.0 < marker);
    lab.await_commit(returning);
    lab.recover();
    assert_eq!(lab.h.players[previous].end, Some(end));
    let resume = lab.h.players[returning].start.unwrap();
    assert!(start < end && end < resume);
    let game = lab.nodes[returning].game();
    assert_eq!(game.prior_self, end - start);
    assert!(game.sampled > 0 && game.confirmed > resume + 7);
}

#[test]
fn sealing_on_either_side_of_the_marker_handoff() {
    for prefix in [0, 2] {
        for queued in [true, false] {
            let mut lab = Lab::fixed(2, 8);
            lab.turns(16);
            let c = lab.offer(
                2,
                Admission {
                    lead: 4,
                    prefix,
                    ..POLICY
                },
            );
            lab.await_commit(c);
            let marker = lab.h.players[0].assigned;
            let end = marker + 4 + u32::from(prefix);
            let mut pending = Vec::new();
            lab.attempt(0, Some(&mut pending));
            assert_eq!(pending.len(), 2);
            assert_eq!(lab.h.players[c].marker, Some(marker));
            if !queued {
                lab.apply(pending.remove(0));
            }
            lab.lose(c);
            lab.flush(0, 1);
            lab.flush(1, 0);
            lab.flush(0, 1);
            assert!(lab.recovery[&c].waiting.is_empty());
            assert_eq!(lab.evidence.zero_stops, u32::from(queued));
            assert_eq!(lab.recovery[&c].received, if queued { 0 } else { end });
            assert!(lab.nodes[1].end_receipts.contains(&c));

            let ends = |node: &Node| {
                node.inbox
                    .iter()
                    .filter_map(|u| match u.view() {
                        Update::Left { client, end } => Some((client, end)),
                        _ => None,
                    })
                    .collect::<Vec<_>>()
            };
            assert!(ends(&lab.nodes[1]).is_empty());
            if queued {
                assert!(ends(&lab.nodes[0]).is_empty());
                assert!(lab.h.players[c].end.is_none());
            }
            for update in pending {
                lab.apply(update);
            }
            lab.drain();
            assert_eq!(lab.h.players[c].end, Some(end));
            for node in &lab.nodes[..2] {
                assert_eq!(ends(node), [(IDS[2], Tick(end))]);
            }
            // Settled frames must have only defaults until end, or neither
            // membership change when the period is empty.
            lab.recover();
        }
    }
}

#[test]
fn loss_seals_only_the_packets_processed_before_timer_service() {
    for service in [false, true] {
        let mut lab = Lab::fixed(2, 127);
        lab.turns(11);
        let c = lab.offer(2, POLICY);
        lab.await_commit(c);
        let guest = &mut lab.h.players[1];
        let first = guest.assigned;
        for s in &mut guest.script.samples[first as usize..] {
            s.target = 127;
        }
        guest.script.plan();
        for _ in 0..6 {
            lab.work(1, 1);
        }
        let packets: Vec<_> = lab
            .packets(1)
            .into_iter()
            .filter(|p| p.to == 0 && p.tag == 0)
            .collect();

        // Closing the gap processes only whole packets within 128 records.
        let mut offered = first;
        let mut processed = first;
        for p in &packets {
            assert_eq!(p.range.start, offered);
            offered = p.range.end;
            if offered - first <= 128 {
                processed = offered;
            }
        }
        assert_eq!(offered, lab.h.players[1].assigned);
        assert!(first < processed && processed < offered);
        for p in packets.iter().rev() {
            lab.deliver(p);
        }
        let rx = &lab.nodes[0].incoming[&1];
        assert_eq!((rx.accepted, rx.offered), (processed, offered));
        assert_eq!(lab.nodes[0].net.next_timeout(), Some(Duration::ZERO));
        if service {
            lab.nodes[0]
                .net
                .handle_timeout(Duration::from_millis(lab.now));
            lab.check(0);
        }
        let expected = if service { offered } else { processed };
        assert_eq!(lab.nodes[0].incoming[&1].accepted, expected);
        lab.lose(1);
        assert_eq!(lab.recovery[&1].initial, expected);
        lab.flush(0, c);
        lab.flush(c, 0);
        lab.flush(0, c);
        assert_eq!(lab.h.players[1].end, Some(expected));
        eprintln!(
            "offered {first}..{offered}, accepted through {processed} exclusive before timer, serviced {service}, sealed at {expected}"
        );
        lab.recover();
        lab.turns(140);
        lab.verify(offered + 64);
    }
}

#[test]
fn the_last_shot_and_ack_still_belong_to_the_old_route_until_stop() {
    for (old, survivor) in [(2, 1), (1, 2)] {
        let mut lab = Lab::fixed(3, 8);
        lab.turns(16);
        let tick = lab.h.players[old].assigned;
        lab.work(old, 1);
        let shot = lab
            .packets(old)
            .into_iter()
            .find(|p| p.to == survivor && p.range.contains(&tick))
            .unwrap();
        assert!(lab.h.players[old].input(tick).shot.is_some());

        lab.lose(old);
        assert_eq!(lab.recovery[&old].initial, tick);
        let returning = lab.offer(old, POLICY);

        // The host alone knows about the new connection. The survivor's
        // outgoing gameplay and its reply must use the original generation.
        assert!(lab.deliver(&shot));
        assert_eq!(lab.nodes[survivor].incoming[&old].accepted, tick + 1);
        let mut ack = lab
            .packets(survivor)
            .into_iter()
            .find(|p| p.to == old && p.tag == 1)
            .unwrap();
        assert_eq!(ack.ack, tick + 1);

        lab.work(survivor, 1);
        let outgoing = lab.packets(survivor);
        assert!(outgoing.iter().any(|p| p.to == old && p.tag == 0));
        for p in outgoing.iter().filter(|p| p.to == 0) {
            lab.deliver(p);
        }
        assert!(!lab.nodes[survivor].notices.contains(&old));

        lab.flush(0, survivor);
        lab.flush(survivor, 0);
        lab.flush(0, survivor);
        assert!(lab.evidence.repairs.contains(&(survivor, 0, old, tick)));
        assert_eq!(lab.h.players[old].end, Some(tick + 1));

        lab.await_commit(returning);
        lab.recover();
        assert!(lab.h.players[returning].start.unwrap() > tick + 1);
        assert!(lab.nodes[returning].pin.0 <= tick);
        assert_eq!(
            lab.nodes[returning].game().prior_self,
            tick + 1 - lab.nodes[returning].pin.0
        );

        ack.to = returning;
        reject_old(&mut lab, &ack);
        reject_old(&mut lab, &shot);
    }
}

#[test]
fn a_delayed_arm_targets_the_withdrawn_offer_until_reset() {
    let mut lab = Lab::fixed(2, 8);
    lab.turns(14);
    let old = lab.offer(2, POLICY);
    lab.flush(0, old);
    lab.work(old, 1);
    lab.flush(old, 0);
    lab.flush(0, old);

    // Keep the old Arm in flight across the host's new registration. The
    // matching Reset follows it on the same ordered link.
    let arm = lab.pop(0, 1).unwrap();
    assert_eq!(arm[0], 15);
    lab.lose(old);
    let replacement = lab.offer(2, POLICY);
    lab.control(0, 1, &arm);
    lab.work(1, 1);
    let packets = lab.packets(1);
    assert!(packets.iter().any(|p| p.to == old && p.round.is_some()));

    lab.flush(0, 1);
    assert!(!lab.nodes[1].endpoints.contains_key(&IDS[2]));
    lab.await_commit(replacement);
    lab.recover();
    assert_eq!(lab.nodes[1].endpoints[&IDS[2]], replacement);
}
