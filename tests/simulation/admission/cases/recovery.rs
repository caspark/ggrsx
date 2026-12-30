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

// Drive only the learner and ordered snapshot channel through Ready. No
// gameplay evidence or incumbent echo has reached the host at this point.
pub(super) fn begin_trial(lab: &mut Lab, c: usize) -> u64 {
    for _ in 0..32 {
        lab.flush(0, c);
        lab.work(c, 6);
        lab.flush(c, 0);
        if let Some(number) = lab.nodes[c].round
            && lab.rounds[&number].ready
        {
            lab.flush(0, c);
            assert!(!lab.nodes[c].committed);
            return number;
        }
    }
    panic!("no trial for {c}");
}

#[test]
fn a_disposable_trial_cannot_extend_a_departure() {
    let mut lab = Lab::fixed(2, 8);
    lab.turns(14);
    let c = lab.offer(2, POLICY);
    let number = begin_trial(&mut lab, c);
    let shot = lab.h.players[1].assigned;
    lab.work(1, 1);
    for p in lab.packets(1) {
        assert_eq!(p.to, 0);
        lab.deliver(&p);
    }
    let packet = lab
        .packets(0)
        .into_iter()
        .find(|p| {
            p.to == c
                && p.runs
                    .iter()
                    .any(|r| r.source == 1 && r.trial == Some(number) && r.range.contains(&shot))
        })
        .unwrap();
    assert!(lab.deliver(&packet));
    // There is no tentative guest link. Alice already holds this trial
    // record; the next shot that never reaches Alice cannot be donated.
    lab.work(1, 1);
    assert!(lab.packets(1).iter().all(|p| p.to == 0));
    assert_eq!(lab.nodes[0].net.route(IDS[2]), Some(Route::Preparing));
    lab.lose(1);
    assert_eq!(lab.h.players[1].end, Some(shot + 1));
    lab.drain();
    assert!(lab.evidence.resets > 0);
    lab.recover();
    assert!(lab.nodes[c].notices.is_empty());
}

// Keep the guest links off through commitment. Bob knows the decision;
// Charlie's notice is still in Alice's ordered writer.
fn pending_notice() -> (Lab, usize, Vec<u8>) {
    let mut settings = Scenario::fixed(4, 8);
    settings.interval = 3;
    settings.shortcuts = [[false; 4]; 4];
    let mut lab = Lab::new(2, settings, LIMITS);
    lab.turns(12);
    let c = lab.offer(2, POLICY);
    let won = lab.before_notice(c);
    lab.flush(0, 1);
    assert!(lab.nodes[c].committed && !lab.nodes[c].live);
    (lab, c, won)
}

fn check_private_receipt(lab: &mut Lab, c: usize, until: u32) {
    let round = lab.nodes[c].round.unwrap();
    assert_eq!(lab.rounds[&round].host_only[&1].offered, until);
    assert_eq!(lab.nodes[c].net.route(IDS[1]), Some(Route::Preparing));
    assert!(lab.nodes[c].net.network_stats(IDS[1]).is_none());
    assert_eq!(lab.nodes[c].game().sampled, 0);
    assert!(lab.nodes[c].game().effects.is_empty());
    let replies = lab.packets(c);
    let receipt = replies
        .iter()
        .find(|p| p.ack(1) == Some((until, Some(round))))
        .unwrap();
    assert_eq!(receipt.to, 0);
    assert!(lab.deliver(receipt));
}

#[test]
fn an_ordinary_host_copy_can_beat_both_marker_and_notice() {
    let (mut lab, c, won) = pending_notice();
    lab.work(0, 1);
    let marker = lab.h.players[c].marker.unwrap();
    let delayed = lab
        .packets(0)
        .into_iter()
        .find(|p| p.to == c && p.carries(marker))
        .unwrap();
    let tick = lab.h.players[1].assigned;
    lab.work(1, 1);
    let shot = lab.h.players[1].input(tick).shot.unwrap();
    let sends = lab.packets(1);
    assert!(sends.iter().all(|p| p.to == 0));
    assert!(lab.deliver(sends.iter().find(|p| p.carries(tick)).unwrap()));

    // Alice has assigned the marker, so her relay is no longer a Trial.
    // Charlie hasn't seen it and still uses his round-tagged receipt.
    let relay = lab
        .packets(0)
        .into_iter()
        .find(|p| {
            p.to == c
                && p.runs
                    .iter()
                    .any(|r| r.source == 1 && r.trial.is_none() && r.range.contains(&tick))
        })
        .unwrap();
    assert!(!relay.carries(marker));
    let pending = lab.nodes[c].inbox.len();
    assert!(lab.deliver(&relay));
    assert_eq!(lab.nodes[c].inbox.len(), pending);
    check_private_receipt(&mut lab, c, tick + 1);
    lab.control(0, c, &won);
    assert_eq!(lab.nodes[c].incoming[&1].accepted, tick + 1);
    assert!(lab.deliver(&delayed));
    lab.recover();
    assert!(lab.nodes[0].game().effects.contains(&(IDS[1], shot)));
    assert!(!lab.nodes[c].game().effects.contains(&(IDS[1], shot)));
}

#[test]
fn a_covered_shortcut_does_not_block_the_next_host_receipt() {
    for duplicate in [false, true] {
        let (mut lab, c, won) = pending_notice();
        lab.settings.shortcuts[1][2] = true;
        lab.check(1);
        let number = lab.nodes[c].round.unwrap();
        let qualified = lab.rounds[&number].receipts.clone();
        let pending = lab.nodes[c].inbox.len();
        let first = lab.h.players[1].assigned;
        for tick in first..first + 2 {
            lab.work(1, 1);
            let sends = lab.packets(1);
            let upload = sends.iter().find(|p| p.to == 0 && p.carries(tick)).unwrap();
            let direct = sends.iter().find(|p| p.to == c && p.carries(tick)).unwrap();
            assert!(lab.deliver(upload));
            let relay = lab
                .packets(0)
                .into_iter()
                .find(|p| {
                    p.to == c
                        && p.runs.iter().any(|r| {
                            r.source == 1 && r.trial == Some(number) && r.range.contains(&tick)
                        })
                })
                .unwrap();
            assert!(lab.deliver(&relay));
            assert_eq!(lab.nodes[c].incoming[&1].offered, tick + 1);

            // Only the first, already covered copy varies between arms.
            // The next tick reaches Charlie exclusively through Alice.
            if duplicate && tick == first {
                assert_eq!(direct.own().unwrap().range.end, tick + 1);
                assert!(lab.deliver(direct));
                assert_eq!(lab.nodes[c].incoming[&1].offered, tick + 1);
            }
            assert_eq!(lab.nodes[c].inbox.len(), pending);
            check_private_receipt(&mut lab, c, tick + 1);
            assert_eq!(lab.rounds[&number].receipts, qualified);
        }
        assert_eq!(lab.h.players[c].marker, None);
        lab.control(0, c, &won);
        assert_eq!(lab.nodes[c].incoming[&1].accepted, first + 2);
        lab.recover();
    }
}

#[test]
fn only_the_learner_can_supply_a_shot_before_its_marker() {
    for copy_first in [false, true] {
        let mut lab = Lab::fixed(2, 8);
        lab.turns(12);
        let c = lab.offer(2, POLICY);
        let won = lab.before_notice(c);
        lab.flush(0, 1);
        for i in [0, 1] {
            assert_eq!(lab.nodes[i].net.route(IDS[2]), Some(Route::Committed));
        }
        assert_eq!(lab.nodes[c].net.route(IDS[1]), Some(Route::Preparing));

        // Alice gets no upload. Bob knows the decision, but his single
        // original can arrive on either side of Charlie's ordered notice.
        let shot = lab.h.players[1].assigned;
        lab.work(1, 1);
        let effect = lab.h.players[1].input(shot).shot.unwrap();
        assert_eq!(lab.h.players[1].assigned, shot + 1);
        let packets = lab.packets(1);
        assert!(packets.iter().any(|p| p.to == 0 && p.carries(shot)));
        let mut copies = packets.iter().filter(|p| p.to == c && p.carries(shot));
        let copy = copies.next().unwrap();
        assert!(copies.next().is_none());
        if !copy_first {
            lab.control(0, c, &won);
        }
        let pending = lab.nodes[c].inbox.len();
        assert!(lab.deliver(copy));
        if copy_first {
            let number = lab.nodes[c].round.unwrap();
            assert_eq!(lab.rounds[&number].host_only[&1].offered, shot);
            assert_eq!(lab.nodes[c].incoming[&1].offered, shot + 1);
            assert_eq!(lab.nodes[c].inbox.len(), pending);
            assert!(!lab.nodes[c].live);
            assert_eq!(lab.nodes[c].game().sampled, 0);
            assert_eq!(lab.nodes[c].net.route(IDS[1]), Some(Route::Preparing));
            assert!(lab.nodes[c].net.network_stats(IDS[1]).is_none());
            assert!(
                lab.packets(c)
                    .iter()
                    .all(|p| p.ack(1).is_none_or(|(n, _)| n <= shot))
            );
        }
        assert_eq!(lab.nodes[0].incoming[&1].accepted, shot);
        lab.lose(1);
        assert_eq!(lab.recovery[&1].waiting, BTreeSet::from([c]));
        if copy_first {
            lab.control(0, c, &won);
        }
        assert_eq!(lab.nodes[c].incoming[&1].accepted, shot + 1);
        lab.flush(0, c);
        lab.flush(c, 0);
        assert!(lab.evidence.repairs.contains(&(c, 0, 1, shot)));
        assert_eq!(lab.h.players[1].end, Some(shot + 1));
        assert_eq!(lab.h.players[c].marker, None);
        lab.recover();
        assert!(lab.nodes[0].game().effects.contains(&(IDS[1], effect)));
    }
}

#[test]
fn a_private_successor_needs_its_relayed_basis_before_stop() {
    for fill_before_notice in [None, Some(true), Some(false)] {
        let mut lab = Lab::fixed(2, 8);
        lab.turns(12);
        let c = lab.offer(2, POLICY);
        let won = lab.before_notice(c);
        lab.flush(0, 1);
        let first = lab.h.players[1].assigned;
        let mut packets = vec![];
        for _ in 0..3 {
            lab.work(1, 1);
            packets.extend(lab.packets(1));
        }
        let successor = packets
            .iter()
            .find(|p| p.to == c && p.carries(first + 2))
            .unwrap();
        assert_eq!(successor.own().unwrap().range, first + 1..first + 3);
        assert!(!lab.deliver(successor));
        assert_eq!(lab.nodes[c].incoming[&1].offered, first);

        // Alice has only the missing predecessor. Even when this relay
        // unlocks both held shots, it cannot qualify them as host traffic.
        let upload = packets
            .iter()
            .find(|p| p.to == 0 && p.carries(first))
            .unwrap();
        assert!(lab.deliver(upload));
        let basis = lab
            .packets(0)
            .into_iter()
            .find(|p| {
                p.to == c
                    && p.runs
                        .iter()
                        .any(|r| r.source == 1 && r.range.contains(&first))
            })
            .unwrap();
        if fill_before_notice == Some(true) {
            let pending = lab.nodes[c].inbox.len();
            assert!(lab.deliver(&basis));
            let number = lab.nodes[c].round.unwrap();
            assert_eq!(lab.rounds[&number].host_only[&1].offered, first + 1);
            assert_eq!(lab.nodes[c].incoming[&1].offered, first + 3);
            assert_eq!(lab.nodes[c].inbox.len(), pending);
            assert!(
                lab.packets(c)
                    .iter()
                    .all(|p| p.ack(1).is_none_or(|(n, _)| n <= first))
            );
        }
        lab.control(0, c, &won);
        if fill_before_notice == Some(false) {
            assert!(lab.deliver(&basis));
        }
        let filled = fill_before_notice.is_some();
        assert_eq!(
            lab.nodes[c].incoming[&1].accepted,
            if filled { first + 3 } else { first }
        );
        lab.lose(1);
        lab.flush(0, c);
        if !filled {
            lab.deliver(&basis);
        }
        lab.flush(c, 0);
        assert_eq!(
            lab.h.players[1].end,
            Some(if filled { first + 3 } else { first + 1 })
        );
        for n in first + 1..first + 3 {
            assert_eq!(lab.evidence.repairs.contains(&(c, 0, 1, n)), filled);
        }
        lab.recover();
    }
}

#[test]
fn a_held_shortcut_successor_also_counts_for_recovery() {
    let mut lab = Lab::fixed(2, 8);
    lab.turns(10);
    let c = lab.offer(2, POLICY);
    lab.await_commit(c);
    let first = lab.h.players[1].assigned;
    let mut packets = vec![];
    for _ in 0..7 {
        lab.work(1, 1);
        packets.extend(
            lab.packets(1)
                .into_iter()
                .filter(|p| p.to == c && p.own().is_some()),
        );
    }
    assert_eq!(packets.len(), 7);
    for p in packets[2..].iter().rev() {
        assert!(!lab.deliver(p));
    }
    // The second copy contains both the missing first record and its successor.
    assert!(lab.deliver(&packets[1]));
    assert_eq!(lab.nodes[c].incoming[&1].accepted, first + 7);
    lab.lose(1);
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
        if p.carries(t) {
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
        .find(|p| p.to == 1 && p.own().is_some())
        .unwrap();
    let inbound = lab
        .packets(1)
        .into_iter()
        .find(|p| p.to == 0 && p.own().is_some())
        .unwrap();
    // Replaying old inputs can fail a later stream's tick checks even if
    // the generation check is broken. An older cumulative ACK would still
    // count as contact on the replacement link.
    assert!(lab.deliver(&outbound));
    assert!(lab.deliver(&inbound));
    let mut ack_to_returnee = lab
        .packets(0)
        .into_iter()
        .find(|p| p.to == 1 && p.ack(1).is_some())
        .unwrap();
    let ack_to_host = lab
        .packets(1)
        .into_iter()
        .find(|p| p.to == 0 && p.ack(0).is_some())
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
    let old_number = begin_trial(&mut lab, b);
    let first = lab.h.players[0].assigned;
    let script = &mut lab.h.players[0].script;
    for sample in &mut script.samples[first as usize..] {
        sample.target = 127;
    }
    script.plan();
    lab.work(0, 1);
    // A long fill spans several datagrams. Arrange the next trial's cut
    // exactly at the second packet, so tick checks alone cannot reject it.
    let mut packets = lab.packets(0).into_iter().filter(|p| p.own().is_some());
    let initial = packets.next().unwrap();
    let old = packets.next().unwrap();
    assert_eq!(old.own().unwrap().trial, Some(old_number));
    let range = old.own().unwrap().range.clone();
    assert!(lab.deliver(&initial));
    assert!(lab.deliver(&old));
    let ack = lab
        .packets(b)
        .into_iter()
        .find(|p| p.ack(0) == Some((range.end, Some(old_number))))
        .unwrap();
    // Leave one confirmed record available for the next gameplay proof.
    while lab.nodes[0].game().tip() < range.start + 1 {
        lab.work(0, 1);
    }
    lab.flush(0, b);
    assert_eq!(lab.evidence.resets, 1);
    let current = begin_trial(&mut lab, b);
    assert!(current > old_number);
    assert_eq!(range.start, lab.rounds[&current].cut);
    assert!(lab.nodes[b].game().tip() > lab.nodes[b].pin.0);
    reject_old(&mut lab, &old);
    reject_old(&mut lab, &ack);
    assert!(!lab.nodes[b].committed);
    for p in lab.packets(0) {
        if p.own().is_some_and(|r| r.trial == Some(current)) {
            lab.deliver(&p);
        }
    }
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
            .filter(|p| p.to == 0 && p.own().is_some())
            .collect();

        // Closing the gap processes only whole packets within 128 records.
        let mut offered = first;
        let mut processed = first;
        for p in &packets {
            let run = p.own().unwrap();
            assert_eq!(run.range.start, offered);
            offered = run.range.end;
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
fn the_last_shot_and_have_still_belong_to_the_old_route_until_stop() {
    for (old, survivor) in [(2, 1), (1, 2)] {
        let mut lab = Lab::fixed(3, 8);
        lab.turns(16);
        let tick = lab.h.players[old].assigned;
        lab.work(old, 1);
        let shot = lab
            .packets(old)
            .into_iter()
            .find(|p| p.to == survivor && p.carries(tick))
            .unwrap();
        assert!(lab.h.players[old].input(tick).shot.is_some());

        lab.lose(old);
        assert_eq!(lab.recovery[&old].initial, tick);
        let returning = lab.offer(old, POLICY);

        // The host alone knows about the new connection. The survivor's
        // outgoing gameplay and its reply must use the original generation.
        assert!(lab.deliver(&shot));
        assert_eq!(lab.nodes[survivor].incoming[&old].accepted, tick + 1);
        // Guest receipts now go to Alice. The inner lifetime still names
        // the old stream, not the new offer bearing the same stable ID.
        let have = lab
            .packets(survivor)
            .into_iter()
            .find(|p| p.to == 0 && p.ack(old) == Some((tick + 1, None)))
            .unwrap();
        lab.deliver(&have);
        assert_eq!(lab.recovery[&old].initial, tick);

        lab.work(survivor, 1);
        let outgoing = lab.packets(survivor);
        assert!(outgoing.iter().any(|p| p.to == old && p.own().is_some()));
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

        let mut stale = outgoing
            .into_iter()
            .find(|p| p.to == old && p.own().is_some())
            .unwrap();
        stale.to = returning;
        reject_old(&mut lab, &stale);
        reject_old(&mut lab, &shot);
    }
}

#[test]
fn a_delayed_probe_for_a_withdrawn_offer_cannot_qualify_the_replacement() {
    let mut lab = Lab::fixed(2, 8);
    lab.turns(14);
    let old = lab.offer(2, POLICY);
    let number = begin_trial(&mut lab, old);
    let probe = lab
        .packets(0)
        .into_iter()
        .find(|p| p.to == 1 && p.probe == Some(number))
        .unwrap();
    lab.lose(old);
    let replacement = lab.offer(2, POLICY);
    let current = begin_trial(&mut lab, replacement);
    assert!(current > number);
    // No incumbent trial routes exist. The delayed host probe only elicits
    // an echo for the old round, even after the same ID has registered again.
    assert!(!lab.nodes[1].endpoints.contains_key(&IDS[2]));
    lab.deliver(&probe);
    let echo = lab
        .packets(1)
        .into_iter()
        .find(|p| p.echo.is_some_and(|(n, _)| n == number))
        .unwrap();
    let mut fresh = None;
    for p in lab.packets(0) {
        if p.probe == Some(current) {
            fresh = Some(p);
        } else if p.to == replacement {
            lab.deliver(&p);
        }
    }
    for p in lab.packets(replacement) {
        lab.deliver(&p);
    }
    lab.deliver(&echo);
    lab.flush(0, replacement);
    assert!(!lab.nodes[replacement].committed);
    lab.deliver(&fresh.unwrap());
    lab.drain();
    assert!(lab.nodes[replacement].committed);
    lab.recover();
    assert_eq!(lab.nodes[1].endpoints[&IDS[2]], replacement);
}

#[test]
fn path_evidence_can_beat_the_grant_but_cannot_replace_ready() {
    let mut lab = Lab::fixed(2, 8);
    lab.turns(14);
    let c = lab.offer(2, POLICY);
    lab.flush(0, c);
    lab.work(c, 6);
    lab.flush(c, 0);

    // The writer takes the grant, but its ordered link is slower than
    // either the incumbent round trip or the learner's gameplay path.
    let mut grant = Vec::new();
    while let Some(bytes) = lab.pop(0, c) {
        grant.push(bytes);
    }
    assert_eq!(grant.last().unwrap()[0], 18);
    assert!(lab.nodes[c].round.is_none());
    let burst = lab.packets(0);
    let probe = burst.iter().find(|p| p.probe.is_some()).unwrap();
    let number = probe.probe.unwrap();
    assert_eq!(probe.to, 1);
    assert!(lab.deliver(probe));
    let echo = lab
        .packets(1)
        .into_iter()
        .find(|p| p.echo == Some((number, false)))
        .unwrap();
    assert!(lab.deliver(&echo));
    assert!(lab.rounds[&number].sources.is_empty());

    let trials: Vec<_> = burst.iter().filter(|p| p.to == c).collect();
    assert!(!trials.is_empty());
    for p in &trials {
        assert!(!lab.deliver(p));
    }
    assert!(lab.packets(c).is_empty());

    // Replay the identical trial datagrams with the bases installed.
    for bytes in grant {
        lab.control(0, c, &bytes);
    }
    assert_eq!(lab.nodes[c].round, Some(number));
    for p in trials {
        assert!(lab.deliver(p));
    }
    for p in lab.packets(c) {
        lab.deliver(&p);
    }
    let round = &lab.rounds[&number];
    assert!(round.echoes.contains(&1));
    for source in [0, 1] {
        assert!(round.receipts[&source] > round.cut);
    }

    // A writable link gives the authority a chance to commit. Only the
    // second poll has evidence of verified replay as well as live paths.
    assert!(!round.ready && !lab.nodes[c].committed);
    assert!(lab.pop(0, c).is_none());
    assert!(!lab.nodes[c].committed);
    lab.work(c, 6);
    assert!(!lab.nodes[c].committed);
    lab.flush(c, 0);
    assert!(lab.rounds[&number].ready);
    lab.flush(0, c);
    assert!(lab.nodes[c].committed);
    lab.recover();
}
