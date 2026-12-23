use ggrsx::*;
use serde::{Deserialize, Serialize};
#[derive(Default, Clone, Debug, PartialEq, Serialize, Deserialize)]
struct Sample {
    held: bool,
    command: Option<String>,
}
impl Input for Sample {
    fn predict(&self) -> Self {
        Self {
            held: self.held,
            command: None,
        }
    }
    fn pad(&self) -> Self {
        self.predict()
    }
    fn can_skip(&self, prev: &Self) -> bool {
        self.command.is_none() && self.held == prev.held
    }
}
fn action() -> Sample {
    Sample {
        held: true,
        command: Some("run".into()),
    }
}
#[test]
fn padded_commands_and_edges() {
    let mut session = Session::new(ClientId(9), [], Default::default()).unwrap();
    session.set_input_delay(2).unwrap();
    session.advance_tick(action).unwrap();
    session.set_input_delay(4).unwrap();
    session.advance_tick(action).unwrap();
    for (t, v) in [
        Sample::default(),
        Sample::default(),
        action(),
        action().pad(),
        action().pad(),
        action(),
    ]
    .into_iter()
    .enumerate()
    {
        assert_eq!(session.local_input(Tick(t as u32)), Some(&v));
    }
    session.set_input_delay(0).unwrap();
    session.advance_tick(action).unwrap();
    session.advance_tick(Sample::default).unwrap();
    assert_eq!(session.input_delay(), 4);
    session.advance_tick(Sample::default).unwrap();
    assert_eq!(session.input_delay(), 3);
}
#[test]
fn stalled_retries_do_not_sample_or_retarget() {
    let mut s = Session::new(
        ClientId(9),
        [ClientId(1)],
        Options {
            max_prediction: 0,
            ..Default::default()
        },
    )
    .unwrap();
    assert!(s.advance_tick(action).unwrap().is_none());
    s.set_input_delay(4).unwrap();
    assert!(s.advance_tick(|| unreachable!()).unwrap().is_none());
    assert_eq!(s.input_delay(), 0);
    let mut peer = Session::new(
        ClientId(1),
        [ClientId(9)],
        Options {
            max_prediction: 0,
            ..Default::default()
        },
    )
    .unwrap();
    peer.advance_tick(Sample::default).unwrap();
    s.receive(
        std::time::Duration::ZERO,
        ClientId(1),
        &peer.pop_outgoing().unwrap().bytes,
    );
    let values = s.advance_tick(|| unreachable!()).unwrap().unwrap();
    assert_eq!(values.inputs[0].clients[0].client, ClientId(1));
    assert_eq!(values.inputs[0].clients[1].input, action());
}
