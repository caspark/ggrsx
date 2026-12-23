//! Replay the paths from verification/Search.lean through the public API.
//! Without a trace file, replay the smallest observed disagreement and its aftermath.

use ggrsx::{ClientId, Event, Input, MembershipChange, Options, Session, SessionFailure, Tick};
use serde::{Deserialize, Serialize};
use std::{env, fs, time::Duration};

const A: ClientId = ClientId(0);
const B: ClientId = ClientId(1);
const C: ClientId = ClientId(2);

#[derive(Clone, Default, PartialEq, Serialize, Deserialize)]
struct Button(bool);

impl Input for Button {
    fn predict(&self) -> Self {
        Self(false)
    }

    fn pad(&self) -> Self {
        Self(false)
    }

    fn can_skip(&self, _: &Self) -> bool {
        false
    }
}

struct Observer {
    id: ClientId,
    session: Session<Button>,
    sampled: u32,
    pending: Option<Tick>,
    completed: u32,
    issued: Vec<String>,
    committed: Vec<String>,
    departed: bool,
    failure: Option<Tick>,
    inputs: Option<Vec<u8>>,
    report: Option<Vec<u8>>,
    third: usize,
}

impl Observer {
    fn new(id: ClientId, peer: ClientId) -> Self {
        let options = Options {
            max_prediction: 1,
            ..Options::default()
        };
        Self {
            id,
            session: Session::new(id, [peer, C], options).unwrap(),
            sampled: 0,
            pending: None,
            completed: 0,
            issued: vec![],
            committed: vec![],
            departed: false,
            failure: None,
            inputs: None,
            report: None,
            third: 0,
        }
    }

    fn ask(&mut self, peer: ClientId) {
        assert!(self.pending.is_none());
        let work = self
            .session
            .advance_tick(|| {
                self.sampled += 1;
                Button(true)
            })
            .unwrap();

        if let Some(batch) = work {
            assert!(!batch.steps.is_empty());
            assert!(batch.start.0 <= self.completed && self.completed - batch.start.0 <= 1);
            assert!(batch.start.0 as usize >= self.committed.len());
            self.pending = Some(batch.start);
            self.issued.truncate(batch.start.0 as usize);
            for step in batch.steps {
                let entries = step.inputs.clients;
                assert_eq!(entries[0].client, A);
                assert_eq!(entries[1].client, B);
                assert!(entries[self.id.0 as usize].input.0);
                let press = u8::from(entries[peer.0 as usize].input.0);
                let third = match &entries[2..] {
                    [] => '-',
                    [c] if c.client == C => {
                        if c.input.0 {
                            '1'
                        } else {
                            '0'
                        }
                    }
                    _ => panic!("unexpected roster"),
                };
                let left = match &step.inputs.membership_changes[..] {
                    [] => 0,
                    [MembershipChange::Left(C)] => 1,
                    _ => panic!("unexpected departure"),
                };
                self.issued.push(format!("{press}{third}{left}"));
                assert_eq!(step.snapshot_tick.0 as usize, self.issued.len());
            }
        }
    }

    fn apply(&mut self, code: u8, peer: &Self, third: &[Vec<u8>]) {
        match code {
            b'a' => self.ask(peer.id),
            b'f' => {
                self.pending.take().expect("no worker to finish");
                self.completed = self.issued.len() as u32;
                let end = self.session.confirmed_until().0 as usize;
                self.committed
                    .extend_from_slice(&self.issued[self.committed.len()..end]);
            }
            b'p' => self
                .session
                .receive(Duration::ZERO, peer.id, peer.inputs.as_ref().unwrap()),
            b'c' => {
                self.session.receive(Duration::ZERO, C, &third[self.third]);
                self.third += 1;
            }
            b'd' => self.session.disconnect(C).unwrap(),
            b'r' => self
                .session
                .receive(Duration::ZERO, peer.id, peer.report.as_ref().unwrap()),
            _ => panic!("unknown model action"),
        }

        assert_eq!(self.session.next_tick().0 as usize, self.issued.len());
        assert_eq!(
            self.session.earliest_replay_tick(),
            self.session.confirmed_until()
        );

        match self.session.pop_event() {
            Ok(None) => {}
            Ok(Some(Event::Disconnected(C))) => {
                assert!(!self.departed);
                self.departed = true;
                assert!(self.session.pop_event().unwrap().is_none());
            }
            Err(SessionFailure::HistoryUnavailable(tick)) => {
                self.failure = Some(tick);
                assert_eq!(
                    self.session.pop_event().unwrap_err(),
                    SessionFailure::HistoryUnavailable(tick)
                );
                assert!(self.session.pop_outgoing().is_none());
                assert!(self.session.next_timeout().is_none());
            }
            event => panic!("unexpected event: {event:?}"),
        }

        // No timers or checksum requests run here. An advance sends inputs,
        // a departure sends reports, and we discard standalone receipts.
        while let Some(packet) = self.session.pop_outgoing() {
            if packet.destination == peer.id {
                match code {
                    b'a' => self.inputs = Some(packet.bytes),
                    b'd' | b'r' => self.report = Some(packet.bytes),
                    _ => {}
                }
            }
        }
    }

    fn observation(&self) -> String {
        let tick = |t: Option<Tick>| t.map_or_else(|| "-".into(), |tick| tick.to_string());
        format!(
            "{}:{}:{}:{}:{}:{}:{}:{}:{}",
            self.sampled,
            self.session.inputs_known_until(),
            self.session.confirmed_until(),
            tick(self.pending),
            self.completed,
            u8::from(self.departed),
            tick(self.failure),
            self.issued.concat(),
            self.committed.concat()
        )
    }
}

#[test]
fn compare_session_histories() {
    // C sends both survivors two real input packets before we schedule deliveries.
    let mut c = Session::new(C, [A, B], Options::default()).unwrap();
    let mut third = [vec![], vec![]];
    for _ in 0..2 {
        c.advance_tick(|| Button(true)).unwrap().unwrap();
        while let Some(packet) = c.pop_outgoing() {
            third[packet.destination.0 as usize].push(packet.bytes);
        }
    }

    let Some(path) = env::var_os("GGRSX_TRACES") else {
        // The two games commit different rosters for tick zero. B learns
        // about the conflict too late to take back the press it committed.
        let mut a = Observer::new(A, B);
        let mut b = Observer::new(B, A);
        replay("dafCPApafF", &mut a, &mut b, &third);
        assert_eq!(a.committed, ["1-1"]);
        assert_eq!(b.committed, ["110"]);
        b.apply(b'r', &a, &third[1]);
        assert_eq!(b.failure, Some(Tick(0)));
        return;
    };

    let traces = fs::read_to_string(path).unwrap();
    let mut paths = std::collections::HashSet::new();
    for line in traces.lines() {
        let (path, expected) = line.split_once(' ').unwrap();
        assert!(paths.insert(path), "duplicate path {path}");
        let mut a = Observer::new(A, B);
        let mut b = Observer::new(B, A);
        replay(path, &mut a, &mut b, &third);
        assert_eq!(
            format!("{} {}", a.observation(), b.observation()),
            expected,
            "unexpected observations on path {path}"
        );
    }
    assert_eq!(paths.len(), 304_960, "incomplete graph");
    println!("Compared {} distinct paths", paths.len());
}

fn replay(path: &str, a: &mut Observer, b: &mut Observer, third: &[Vec<Vec<u8>>; 2]) {
    for code in path.bytes() {
        if code.is_ascii_uppercase() {
            b.apply(code.to_ascii_lowercase(), a, &third[1]);
        } else {
            a.apply(code, b, &third[0]);
        }
    }
}
