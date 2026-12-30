use super::*;

/// Run the host game with the authority inbox still in transit. Queue the
/// corresponding assignments and progress, then release both workers.
fn backlog(lab: &mut Lab, ticks: u32) -> Vec<Handoff> {
    let slot = lab.h.pending.take();
    let inbox = std::mem::take(&mut lab.nodes[0].inbox);
    let mut writes = vec![];
    for _ in 0..ticks {
        assert!(lab.attempt(0, Some(&mut writes)));
    }
    lab.h.pending = slot;
    lab.nodes[0].inbox = inbox;
    writes
}

#[test]
fn a_held_marker_cannot_ground_an_early_forward() {
    let mut settings = Scenario::fixed(3, 8);
    settings.target = 64;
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
    lab.await_commit(c);
    for update in backlog(&mut lab, 6) {
        lab.apply(update);
    }
    lab.work(0, 1);
    let marker = lab.h.players[c].marker.unwrap();
    let burst = lab.packets(0);
    let held = burst
        .iter()
        .find(|p| p.to == 1 && p.carries(marker))
        .unwrap();
    assert!(held.own().unwrap().range.start > lab.nodes[1].incoming[&0].accepted);
    assert!(!lab.deliver(held));
    assert!(!lab.nodes[1].incoming.contains_key(&c));

    // Charlie can already send. Bob received exactly the same announcement
    // bytes, but lacks the earlier authority inputs needed to decode them.
    for p in burst.iter().filter(|p| p.to == c) {
        lab.deliver(p);
    }
    for _ in 0..5 {
        lab.work(c, 6);
        if lab.nodes[c].game().sampled > 0 {
            break;
        }
    }
    let upload = lab
        .packets(c)
        .into_iter()
        .find(|p| p.to == 0 && p.carries(marker))
        .unwrap();
    assert!(lab.deliver(&upload));
    let early = lab
        .packets(0)
        .into_iter()
        .find(|p| p.to == 1 && p.runs.iter().any(|r| r.source == c))
        .unwrap();
    assert!(!early.carries(marker));
    assert!(!lab.deliver(&early));
    assert!(!lab.nodes[1].incoming.contains_key(&c));

    // Filling the gap releases the decision, not the rejected forward.
    for p in burst.iter().filter(|p| p.to == 1 && !p.carries(marker)) {
        lab.deliver(p);
    }
    assert_eq!(lab.nodes[1].incoming[&c].offered, marker);
    assert_eq!(
        lab.nodes[1]
            .net
            .network_stats(IDS[2])
            .unwrap()
            .received_until,
        Tick(marker)
    );
    lab.recover();
}

#[test]
fn deadline_inclusive_fill_reaches_the_full_direct_window() {
    let mut lab = Lab::fixed(1, 127);
    lab.turns(6);
    let b = lab.offer(
        1,
        Admission {
            lead: 108,
            prefix: 127,
            ..POLICY
        },
    );
    let won = lab.before_notice(b);
    let c = lab.h.players[0].assigned;
    let (_, latest) = lab.h.pending.unwrap();
    assert_eq!(latest, c + 20);
    let queued = backlog(&mut lab, 20);
    for update in queued {
        lab.apply(update);
    }
    let script = &mut lab.h.players[0].script;
    for sample in &mut script.samples[latest as usize..] {
        sample.target = 127;
    }
    script.plan();
    lab.work(0, 1);
    assert_eq!(lab.h.players[b].marker, Some(latest));
    assert_eq!(lab.h.players[0].assigned, latest + 128);
    assert_eq!(lab.h.players[b].first(), c + 255);
    for _ in 0..400 {
        lab.work(0, 1);
    }
    let stats = lab.nodes[0].net.network_stats(IDS[1]).unwrap();
    assert_eq!((stats.acked_until, stats.unacked_inputs), (Tick(c), 510));
    assert_eq!(lab.nodes[0].game().tip(), c + 255 + 127);
    let burst = lab.packets(0);
    let mut next = c;
    for p in &burst {
        if let Some(run) = p.own() {
            assert_eq!(run.range.start, next);
            next = run.range.end;
        }
        lab.deliver(p);
    }
    assert_eq!(next, c + 510);
    assert_eq!(
        lab.nodes[b]
            .net
            .network_stats(IDS[0])
            .unwrap()
            .received_until,
        Tick(next)
    );
    lab.control(0, b, &won);
    lab.recover();
}

#[test]
fn the_511th_unmarked_assignment_does_not_owe_a_receipt() {
    let mut lab = Lab::fixed(1, 8);
    lab.turns(8);
    let b = lab.offer(1, POLICY);
    let won = lab.before_notice(b);
    lab.control(0, b, &won);
    let c = lab.h.players[0].assigned;
    let (_, latest) = lab.h.pending.unwrap();
    let queued = backlog(&mut lab, 511);
    // One assignment, then completed progress, per solo tick. The first
    // unmarked assignment at T ends the obligation, not the progress at T.
    assert_eq!(queued.len(), 2 * 511);
    for (index, update) in queued.into_iter().enumerate() {
        lab.apply(update);
        let until = c + (index / 2) as u32 + 1;
        let stats = lab.nodes[0].net.network_stats(IDS[1]);
        assert_eq!(stats.is_some(), until <= latest);
        if let Some(stats) = stats {
            assert_eq!(stats.acked_until.0 + stats.unacked_inputs, until);
        } else if lab.nodes[b].connected {
            assert_eq!(until, latest + 1);
            assert!(
                matches!(lab.nodes[0].net.pop_event().unwrap(),Some(Event::Disconnected{client,reason:Departure::Kicked}) if client==IDS[1])
            );
            let kicked = lab.nodes[0].net.pop_reliable(IDS[1]).unwrap();
            lab.nodes[b].net.receive_reliable(IDS[0], &kicked);
            assert!(matches!(
                lab.nodes[b].net.pop_event().unwrap(),
                Some(Event::Kicked)
            ));
            lab.nodes[b].connected = false;
        }
        lab.check(0);
    }
    assert!(!lab.nodes[b].connected);
    assert_eq!(lab.h.players[0].assigned, c + 511);
    lab.recover();
    assert!(lab.h.players[b].start.is_none());
}

fn freeze_guest_before_commit(first_stall: bool) -> (Lab, usize) {
    let mut settings = Scenario::fixed(4, 0);
    settings.players[0].replay = 2;
    let mut lab = Lab::new(2, settings, LIMITS);
    let script = &mut lab.h.players[0].script;
    for sample in &mut script.samples {
        sample.target = 2;
    }
    script.plan();
    lab.turns(16);
    let b = lab.offer(2, POLICY);

    // Freeze the old guest. Stop just before the first stall, or after
    // consuming its sample so that the next attempt is an empty retry.
    for _ in 0..4 {
        if first_stall && lab.nodes[0].game().tip() == lab.h.players[1].assigned {
            break;
        }
        lab.work(0, 1);
        lab.drain();
    }
    assert_eq!(lab.nodes[0].game().tip(), lab.h.players[1].assigned);
    for _ in 0..5 {
        lab.work(b, 5);
        lab.drain();
    }
    // Service the mandatory host retry timer with both game workers frozen.
    lab.now += 101;
    lab.nodes[0]
        .net
        .handle_timeout(Duration::from_millis(lab.now));
    lab.drain();
    assert_eq!(lab.h.pending.unwrap().0, b);
    (lab, b)
}

#[test]
fn a_fresh_stall_announces_even_if_the_new_route_then_closes() {
    let (mut lab, c) = freeze_guest_before_commit(true);
    let tip = lab.nodes[0].game().tip();
    assert_eq!(lab.nodes[0].game().sampled, tip);
    let slot = lab.h.players[0].assigned;
    assert!(!lab.attempt(0, None));
    assert_eq!(lab.h.players[c].marker, Some(slot));
    assert_eq!(lab.nodes[0].game().sampled, tip + 1);
    let packets = lab.packets(0);
    assert!(packets.iter().any(|p| p.to == c && p.carries(slot)));
    lab.lose(c);
    assert_eq!(lab.recovery[&c].first, Some(lab.h.players[c].first()));
    lab.drain();
    assert_eq!(lab.h.players[c].end, Some(lab.h.players[c].first()));
    for p in &packets {
        if p.to == 1 {
            lab.deliver(p);
        }
    }
    assert!(!lab.attempt(0, None));
    assert_eq!(lab.nodes[0].game().sampled, tip + 1);
    lab.recover();
}

#[test]
fn an_authority_retry_and_a_skipped_sample_do_not_announce() {
    let (mut lab, b) = freeze_guest_before_commit(false);
    let tip = lab.nodes[0].game().tip();
    let sampled = lab.nodes[0].game().sampled;
    assert_eq!(sampled, tip + 1);
    let slot = lab.h.players[0].assigned;
    for _ in 0..3 {
        lab.work(0, 1);
    }
    assert_eq!(lab.nodes[0].game().sampled, sampled);
    assert_eq!(lab.h.players[b].marker, None);
    let script = &mut lab.h.players[0].script;
    let held = script.inputs[(slot - 1) as usize].held;
    script.samples[sampled as usize].target = 1;
    script.samples[sampled as usize].controls = Controls {
        held,
        ..Default::default()
    };
    script.plan();
    lab.work(1, 1);
    lab.drain();
    lab.work(0, 1);
    assert_eq!(lab.nodes[0].game().tip(), tip + 1);
    lab.work(0, 1);
    assert_eq!(lab.nodes[0].game().skipped, 1);
    assert_eq!(lab.h.players[b].marker, None);
    lab.turns(6);
    assert_eq!(lab.h.players[b].marker, Some(slot));
    lab.recover();
}

#[test]
fn history_mismatch_fails_only_the_learner_but_live_reports_are_compared() {
    let mut lab = Lab::fixed(1, 8);
    lab.turns(8);
    let b = lab.offer(1, POLICY);
    for _ in 0..5 {
        lab.work(0, 1);
    }
    while let Some(bytes) = lab.pop(0, b) {
        let items = traffic::history_items(&bytes);
        if items.iter().any(|item| item[0] == 13) {
            let mut changed = Vec::new();
            if bytes[0] == 25 {
                changed.push(25);
            }
            let mut altered = false;
            for item in items {
                // Only the transmitted checksum changes. The observer must
                // still account for every original input in this envelope.
                lab.observe_control(0, b, item);
                if item[0] == 13 && !altered {
                    let (tick, sum) = read::<(u32, Option<u128>)>(&item[1..]);
                    assert_eq!(tick, 9);
                    changed.extend(
                        postcard::to_allocvec(&(13u32, tick, Some(sum.unwrap() ^ 1))).unwrap(),
                    );
                    altered = true;
                } else {
                    changed.extend_from_slice(item);
                }
            }
            lab.nodes[b].net.receive_reliable(IDS[0], &changed);
            break;
        }
        lab.control(0, b, &bytes);
    }
    lab.restore(b);
    let learner = &mut lab.nodes[b];
    let game = learner.game.as_mut().unwrap();
    assert!(game.attempt(
        b,
        &mut lab.h,
        std::mem::take(&mut learner.inbox),
        &mut learner.net,
        None
    ));
    for _ in 0..2 {
        assert_eq!(
            learner.net.pop_event().unwrap_err(),
            SessionFailure::ReplayMismatch(Tick(9))
        );
    }
    assert!(learner.net.pop_reliable(IDS[0]).is_none());
    learner.connected = false;
    lab.nodes[0].net.connection_lost(IDS[1]);
    lab.check(0);

    let fresh = lab.offer(1, POLICY);
    lab.await_commit(fresh);
    lab.turns(30);
    let tick = *lab.nodes[fresh].checksums.last().unwrap() + 3;
    let mut report = None;
    for _ in 0..8 {
        for i in [0, fresh] {
            lab.work(i, 1);
            for p in lab.packets(i) {
                lab.deliver(&p);
            }
        }
        if report.is_none() {
            report = lab.pop(fresh, 0);
        }
    }
    let bytes = report.unwrap();
    let value = lab.nodes[0].game().actual[tick as usize];
    assert_eq!(read::<(u32, u32, u128)>(&bytes), (4, tick, value));
    let bad = postcard::to_allocvec(&(4u32, tick, value ^ 1)).unwrap();
    lab.nodes[0].net.receive_reliable(IDS[1], &bad);
    let Some(Event::Desync(diff)) = lab.nodes[0].net.pop_event().unwrap() else {
        panic!("missing live mismatch")
    };
    assert_eq!(
        diff,
        Desync {
            tick: Tick(tick),
            first: (IDS[0], value),
            second: (IDS[1], value ^ 1)
        }
    );
    lab.check(0);
    lab.lose(fresh);
    lab.nodes[0].net.receive_reliable(IDS[1], &bad);
    lab.check(0);
    lab.recover();
}

#[test]
fn a_stalled_snapshot_reader_can_lose_history_but_not_halt_play() {
    for limits in [
        JoinLimits {
            ticks: 10,
            ..LIMITS
        },
        JoinLimits {
            bytes: 740,
            ..LIMITS
        },
    ] {
        let mut lab = Lab::new(1, Scenario::fixed(4, 0), limits);
        lab.turns(16);
        let b = lab.offer(1, POLICY);
        let begin = lab.pop(0, b).unwrap();
        lab.control(0, b, &begin);
        for _ in 0..40 {
            lab.work(0, 1);
        }
        assert_eq!(lab.nodes[0].game().confirmed, 56);
        lab.flush(0, b);
        assert_eq!(lab.evidence.cancellations, 1);
        assert!(!lab.nodes[b].connected);
        let fresh = lab.offer(1, POLICY);
        lab.await_commit(fresh);
        lab.recover();
    }
}

#[test]
fn cancelled_and_frozen_transfers_do_not_gate_an_independent_join() {
    let mut lab = Lab::fixed(2, 8);
    lab.turns(10);
    let frozen = lab.offer(2, POLICY);
    let next = lab.offer(3, POLICY);
    for _ in 0..50 {
        for i in [0, 1, next] {
            lab.work(i, 4);
        }
        lab.drain();
    }
    for i in [0, 1] {
        assert_eq!(lab.nodes[i].game().tip(), 60);
    }
    assert!(lab.nodes[next].game().sampled > 0);
    assert!(lab.nodes[frozen].game.is_none());
    assert_eq!(lab.nodes[0].net.route(IDS[2]), Some(Route::Preparing));
    assert!(lab.nodes[0].net.cancel(IDS[2]));
    lab.drain();
    assert_eq!(lab.evidence.cancellations, 1);
    let lost = lab.offer(2, POLICY);
    lab.flush(0, lost);
    assert!(lab.nodes[lost].net.snapshot_tick().is_some());
    lab.lose(lost);
    let replacement = lab.offer(2, POLICY);
    lab.await_commit(replacement);
    lab.recover();
}

#[test]
fn pacing_at_entry_uses_a_delivered_activation_before_game_service() {
    for lead in [0, 5] {
        let mut settings = Scenario::fixed(4, 8);
        settings.interval = 1;
        for player in &mut settings.players {
            player.delay = 3;
        }
        let mut lab = Lab::new(1, settings, LIMITS);
        lab.turns(16);
        let c = lab.offer(
            2,
            Admission {
                lead,
                prefix: 3,
                max_lag: 40,
            },
        );
        lab.await_commit(c);
        lab.work(c, 16);
        let marker = lab.h.players[0].assigned;
        assert_eq!(lab.nodes[c].game().tip(), marker);
        assert_eq!(lab.nodes[c].game().sampled, 0);
        lab.work(0, 1);
        assert_eq!(lab.h.players[c].marker, Some(marker));
        assert_eq!(lab.nodes[c].net.route(IDS[0]), Some(Route::Committed));
        let packet = lab
            .packets(0)
            .into_iter()
            .find(|p| p.carries(marker))
            .unwrap();
        lab.now += 40;
        assert!(lab.deliver(&packet));
        assert!(lab.nodes[c].game().rollback.catching_up());
        let join = Tick(marker + u32::from(lead));
        assert!(lab.nodes[c].inbox.iter().any(|f| {
            f.activations()
                .any(|(id, _, t, _)| id == IDS[2] && t == join)
        }));
        lab.now += 250;
        lab.nodes[0]
            .net
            .handle_timeout(Duration::from_millis(lab.now));
        let ping = lab
            .packets(0)
            .into_iter()
            .find(|p| {
                p.bytes[0] != 0
                    && matches!(
                        postcard::take_from_bytes::<(u64, u8)>(&p.bytes),
                        Ok(((_, 2), _))
                    )
            })
            .unwrap();
        lab.now += 40;
        assert_eq!(lab.deliver(&ping), lead == 0);
        let route = if lead == 0 {
            Route::Playing
        } else {
            Route::Committed
        };
        assert_eq!(lab.nodes[c].net.route(IDS[0]), Some(route));
        lab.work(c, 1);
        lab.recover();
    }
}
