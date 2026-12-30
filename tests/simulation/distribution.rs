//! Fixed-roster delivery races. All paths carry unmodified datagrams; the
//! transport never fabricates a missing input, retransmission or receipt.

use super::{
    Transport,
    mesh::Mesh,
    scenario::{IDS, Scenario},
};
use ggrsx::{Departure, Tick};

#[test]
fn a_frozen_host_forwards_an_original_without_waiting_for_a_row() {
    let mut mesh = Mesh::star(Scenario::fixed(4, 8));
    let upload = mesh.turn(1);
    assert!(!upload.is_empty());
    for p in upload {
        assert_eq!(p.dest, 0);
        mesh.receive(&p);
    }
    assert_eq!(mesh.nodes[0].incoming[1].until, 1);
    for p in mesh.packets(0) {
        // Lose only Charlie's copy. Dana does not wait for Charlie, or
        // for Alice's first input, before receiving Bob's command.
        if p.dest != 2 {
            mesh.receive(&p);
        }
    }
    assert_eq!(mesh.nodes[2].produced[1].until, 0);
    assert_eq!(mesh.nodes[3].produced[1].until, 1);
    assert_eq!(mesh.nodes[0].game.sampled, 0);
    assert_eq!(mesh.nodes[0].game.completed, 0);
    // Nobody samples again until the lost final packet is retried.
    for _ in 0..8 {
        if mesh.nodes[2].produced[1].until == 1 {
            break;
        }
        mesh.time += 100;
        mesh.timer(0);
        for p in mesh.packets(0) {
            mesh.receive(&p);
        }
    }
    assert_eq!(mesh.nodes[2].produced[1].until, 1);
    assert_eq!(mesh.nodes[1].assigned, 1);
    Transport::default().heal(&mut mesh);
    for n in &mesh.nodes {
        assert!(n.game.shots.contains(&(IDS[1], 0)));
    }
}

#[test]
fn only_a_real_shortcut_can_rescue_the_unheard_shot() {
    for direct in [false, true] {
        let mut mesh = Mesh::star(Scenario::fixed(3, 8));
        if direct {
            mesh.shortcut(1, 2, true);
        }
        let mut copies = 0;
        for p in mesh.turn(1) {
            if p.dest == 2 {
                copies += 1;
                mesh.receive(&p);
                mesh.receive(&p);
            }
        }
        let end = u32::from(direct);
        assert_eq!(copies, end);
        assert_eq!(mesh.nodes[2].produced[1].until, end);
        // A shortcut is a real input, not a prediction hint. Charlie may
        // confirm Bob's shot while Alice still has no copy of it.
        for p in mesh.turn(0) {
            if p.dest == 2 {
                mesh.receive(&p);
            }
        }
        // No reciprocal shortcut. Even a genuine possession report cannot
        // acknowledge an upload Alice never accepted.
        for p in mesh.turn(2) {
            assert_eq!(p.dest, 0);
            mesh.receive(&p);
        }
        assert_eq!(mesh.nodes[2].game.committed, end);
        assert_eq!(mesh.nodes[2].game.shots.contains(&(IDS[1], 0)), direct);
        assert_eq!(mesh.possession[2][1], end);
        assert_eq!(mesh.nodes[0].produced[1].until, 0);
        assert_eq!(
            mesh.nodes[1].net.network_stats(IDS[0]).unwrap().acked_until,
            Tick(0)
        );
        mesh.remove(1, Departure::Lost);
        mesh.flush(0, 2);
        mesh.flush(2, 0);
        mesh.flush(0, 2);
        assert_eq!(mesh.reference.ends[1], Some(end));
        assert_eq!(mesh.coverage.transferred, end);
        Transport::default().heal(&mut mesh);
        for i in [0, 2] {
            assert_eq!(mesh.nodes[i].game.shots.contains(&(IDS[1], 0)), direct);
        }
    }
}

#[test]
fn a_host_predecessor_unlocks_direct_commands_before_loss() {
    let mut mesh = Mesh::star(Scenario::fixed(3, 8));
    mesh.shortcut(1, 2, true);
    let first = mesh.turn(1).into_iter().find(|p| p.dest == 0).unwrap();
    mesh.turn(1);
    for p in mesh.turn(1) {
        if p.dest == 2 {
            mesh.receive(&p);
        }
    }
    assert_eq!(mesh.nodes[2].produced[1].until, 0);
    mesh.receive(&first);
    for p in mesh.packets(0) {
        if p.dest == 2 {
            mesh.receive(&p);
        }
    }
    assert_eq!(mesh.nodes[0].produced[1].until, 1);
    assert_eq!(mesh.nodes[2].produced[1].until, 3);
    mesh.shortcut(1, 2, false);
    mesh.remove(1, Departure::Lost);
    mesh.flush(0, 2);
    mesh.flush(2, 0);
    mesh.flush(0, 2);
    assert_eq!(mesh.reference.ends[1], Some(3));
    assert_eq!(mesh.coverage.transferred, 2);
    Transport::default().heal(&mut mesh);
    for i in [0, 2] {
        for n in 0..3 {
            assert!(mesh.nodes[i].game.shots.contains(&(IDS[1], n)));
        }
    }
}

#[test]
fn a_packed_relay_can_overlap_a_shortcut_in_either_order() {
    for shortcut_first in [false, true] {
        let mut settings = Scenario::fixed(4, 8);
        settings.target = 1200;
        let mut mesh = Mesh::star(settings);
        mesh.shortcut(1, 3, true);
        let mut direct = None;
        for source in [1, 2] {
            for p in mesh.turn(source) {
                if p.dest == 3 {
                    direct = Some(p);
                } else {
                    assert_eq!(p.dest, 0);
                    mesh.receive(&p);
                }
            }
        }
        let copy = direct.unwrap();
        let packed = mesh
            .packets(0)
            .into_iter()
            .find(|p| p.dest == 3 && p.run(1).is_some() && p.run(2).is_some())
            .unwrap();
        let pair = if shortcut_first {
            [&copy, &packed]
        } else {
            [&packed, &copy]
        };
        mesh.receive(pair[0]);
        assert_eq!(mesh.nodes[3].produced[1].until, 1);
        assert_eq!(mesh.nodes[3].produced[2].until, u32::from(!shortcut_first));
        mesh.receive(pair[1]);
        mesh.receive(&packed);
        for source in [1, 2] {
            assert_eq!(mesh.nodes[3].produced[source].until, 1);
        }
        Transport::default().heal(&mut mesh);
    }
}

#[test]
fn the_opening_shortcut_carries_its_own_basis_even_when_split() {
    for delay in [2, 4, 127] {
        for target in [64, 1200] {
            let mut settings = Scenario::fixed(3, 8);
            settings.players[1].delay = delay;
            settings.target = target;
            let mut mesh = Mesh::star(settings);
            mesh.shortcut(1, 2, true);
            let (uploads, copies): (Vec<_>, Vec<_>) =
                mesh.turn(1).into_iter().partition(|p| p.dest == 0);
            assert!(!uploads.is_empty());
            if target == 64 && delay == 127 {
                assert!(copies.len() > 1);
            }
            // Deliver the first packet last. No relay or retry helps, and
            // nobody samples another input to push out an unfinished fill.
            for p in copies.iter().rev() {
                assert_eq!(mesh.nodes[2].produced[1].until, 0);
                mesh.receive(p);
            }
            assert_eq!(mesh.nodes[2].produced[1].until, delay + 1);
            assert_eq!(mesh.nodes[0].produced[1].until, 0);
            for p in uploads {
                mesh.receive(&p);
            }
            assert_eq!(mesh.nodes[0].produced[1].until, delay + 1);
            for p in mesh.packets(0) {
                mesh.receive(&p);
            }
            assert_eq!(mesh.nodes[2].produced[1].until, delay + 1);
            Transport::default().heal(&mut mesh);
        }
    }
}
