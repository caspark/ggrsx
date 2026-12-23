mod stubs;

use std::{
    collections::HashMap,
    net::{Ipv4Addr, SocketAddr},
    sync::{Arc, Mutex},
    time::Duration,
};

use ggrsx::{
    GgrsRequest, InputStatus, Message, NonBlockingSocket, P2PSession, PlayerType, SessionBuilder,
};
use stubs::{GameStub, StubConfig, StubInput};

type Inboxes = Arc<Mutex<HashMap<SocketAddr, Vec<(SocketAddr, Message)>>>>;

// Packets are delivered only when the receiving session is polled or advanced by the test.
struct MemorySocket {
    address: SocketAddr,
    inboxes: Inboxes,
}

impl NonBlockingSocket<SocketAddr> for MemorySocket {
    fn send_to(&mut self, msg: &Message, addr: &SocketAddr) {
        self.inboxes.lock().unwrap().entry(*addr).or_default().push((self.address, msg.clone()));
    }

    fn receive_all_messages(&mut self) -> Vec<(SocketAddr, Message)> {
        self.inboxes.lock().unwrap().remove(&self.address).unwrap_or_default()
    }
}

fn start_peers<const N: usize>(sparse_saving: bool) -> [P2PSession<StubConfig>; N] {
    let addresses: [_; N] =
        std::array::from_fn(|i| SocketAddr::from((Ipv4Addr::LOCALHOST, i as u16)));
    let inboxes = Inboxes::default();
    std::array::from_fn(|local| {
        let mut builder = SessionBuilder::new()
            .with_num_players(N)
            .expect("a peer group needs at least one player")
            .with_preconnected_peers()
            .with_sparse_saving_mode(sparse_saving)
            .with_disconnect_timeout(Duration::from_secs(3600))
            .with_disconnect_notify_delay(Duration::from_secs(3600));
        for (handle, &address) in addresses.iter().enumerate() {
            let player =
                if handle == local { PlayerType::Local } else { PlayerType::Remote(address) };
            builder = builder.add_player(player, handle).unwrap();
        }
        builder
            .start_p2p_session(MemorySocket { address: addresses[local], inboxes: inboxes.clone() })
            .unwrap()
    })
}

fn advance(
    session: &mut P2PSession<StubConfig>,
    handle: usize,
    inp: u32,
) -> Vec<GgrsRequest<StubConfig>> {
    session.add_local_input(handle, StubInput { inp }).unwrap();
    session.advance_frame().unwrap()
}

fn assert_disconnect_without_replay(requests: &[GgrsRequest<StubConfig>], handle: usize) {
    let mut steps = requests.iter().filter_map(|request| match request {
        GgrsRequest::AdvanceFrame { inputs } => Some(&inputs[handle]),
        GgrsRequest::LoadGameState { frame, .. } => panic!("unexpected rollback to frame {frame}"),
        GgrsRequest::SaveGameState { .. } => None,
    });
    let (input, status) = steps.next().expect("expected one new tick");
    assert_eq!((input.inp, *status), (0, InputStatus::Disconnected));
    assert!(steps.next().is_none(), "expected only one new tick");
}

#[test]
fn disconnect_before_first_tick_does_not_rollback() {
    let [mut session, _peer] = start_peers(false);
    assert_eq!(session.current_frame(), 0);
    session.disconnect_player(1).unwrap();
    let requests = advance(&mut session, 0, 0);
    assert_disconnect_without_replay(&requests, 1);
    GameStub::new().handle_requests(requests);
}

#[test]
fn caught_up_disconnect_does_not_rollback() {
    for sparse_saving in [false, true] {
        let [mut session, mut peer] = start_peers(sparse_saving);
        GameStub::new().handle_requests(advance(&mut peer, 1, 1));
        let mut game = GameStub::new();
        game.handle_requests(advance(&mut session, 0, 0));
        assert_eq!(game.gs.state, -1, "frame 0 must include the peer's received input");
        assert_eq!(session.current_frame(), 1);

        session.disconnect_player(1).unwrap();
        let requests = advance(&mut session, 0, 0);
        assert_disconnect_without_replay(&requests, 1);
        game.handle_requests(requests);
        assert_eq!((game.gs.frame, game.gs.state), (2, 1));
    }
}

#[test]
fn propagated_disconnect_at_current_frame_does_not_rollback() {
    let [mut session, mut reporter, mut departing] = start_peers(false);
    GameStub::new().handle_requests(advance(&mut departing, 2, 1));
    let mut game = GameStub::new();
    game.handle_requests(advance(&mut session, 0, 0));
    assert_eq!(session.current_frame(), 1);

    // The reporter has player 2's frame 0 input but hasn't simulated frame 0 itself.
    reporter.poll_remote_clients();
    reporter.disconnect_player(2).unwrap();
    GameStub::new().handle_requests(advance(&mut reporter, 1, 0));

    let requests = advance(&mut session, 0, 0);
    assert_disconnect_without_replay(&requests, 2);
    game.handle_requests(requests);
    assert_eq!(game.gs.frame, 2);
}

#[test]
fn overlapping_disconnects_replay_from_the_earliest_correction() {
    // Earliest first would lose frame 1 with a last-writer-wins disconnect marker.
    for departures in [[2, 1], [1, 2]] {
        let [mut session, mut early_peer, mut late_peer] = start_peers(false);
        GameStub::new().handle_requests(advance(&mut early_peer, 1, 1));
        let mut late_game = GameStub::new();
        for _ in 0..2 {
            late_game.handle_requests(advance(&mut late_peer, 2, 1));
        }
        let mut game = GameStub::new();
        for _ in 0..4 {
            game.handle_requests(advance(&mut session, 0, 0));
        }
        assert_eq!((game.gs.frame, game.gs.state), (4, -4));

        // Add a separate prediction error at frame 2, between the disconnect cutoffs (1 and 3).
        late_game.handle_requests(advance(&mut late_peer, 2, 2));
        session.poll_remote_clients();
        for handle in departures {
            session.disconnect_player(handle).unwrap();
        }
        let requests = advance(&mut session, 0, 0);
        let load_from = requests.iter().find_map(|request| match request {
            GgrsRequest::LoadGameState { frame, .. } => Some(*frame),
            _ => None,
        });
        game.handle_requests(requests);
        assert_eq!((load_from, game.gs.frame, game.gs.state), (Some(1), 5, 7), "{departures:?}");
    }
}
