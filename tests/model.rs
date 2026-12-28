//! Replay the paths from verification/Search.lean through the public API.
//! Without a trace file, check recovery from unequal input delivery.

use ggrsx::{
    ClientId, Event, Input, MembershipChange, Options, Session, SessionFailure, SyncTest, Tick,
};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, HashSet, VecDeque},
    env,
    fmt::Write,
    fs::File,
    hash::{DefaultHasher, Hash, Hasher},
    io::{BufRead, BufReader},
    num::{NonZeroU16, NonZeroU32},
    time::Duration,
};

#[derive(Clone, Default, PartialEq, Serialize, Deserialize)]
struct Button(u8);

impl Input for Button {
    fn predict(&self) -> Self {
        Self(0)
    }

    fn pad(&self) -> Self {
        Self(7)
    }

    fn can_skip(&self, _: &Self) -> bool {
        false
    }
}

struct Game {
    session: Session<Button>,
    sampled: u32,
    pending: Option<Tick>,
    checksums: Vec<Tick>,
    completed: usize,
    issued: Vec<String>,
    committed: Vec<String>,
}

impl Game {
    fn new(session: Session<Button>) -> Self {
        Self {
            session,
            sampled: 0,
            pending: None,
            checksums: vec![],
            completed: 0,
            issued: vec![],
            committed: vec![],
        }
    }

    fn ask(&mut self, value: u8) {
        assert!(self.pending.is_none());
        let previous = self.session.confirmed_until();
        let work = self
            .session
            .advance_tick(|| {
                self.sampled += 1;
                Button(value)
            })
            .unwrap();

        if let Some(batch) = work {
            let start = batch.start.0 as usize;
            assert!(!batch.steps.is_empty());
            assert!(batch.start >= previous && start >= self.committed.len());
            assert!(
                start <= self.completed && self.completed - start <= self.session.rollback_window()
            );
            self.pending = Some(batch.start);
            self.issued.truncate(start);

            for step in batch.steps {
                let mut frame = String::new();
                for entry in step.inputs.clients {
                    write!(frame, "{}={},", entry.client.0, entry.input.0).unwrap();
                }
                for MembershipChange::Left(id) in step.inputs.membership_changes {
                    write!(frame, "L{},", id.0).unwrap();
                }
                if step.needs_checksum {
                    self.checksums.push(step.snapshot_tick);
                    frame.push('#');
                }
                frame.push(';');
                self.issued.push(frame);
                assert_eq!(step.snapshot_tick.0 as usize, self.issued.len());
            }
        }
    }

    fn finish(&mut self, checksum: u128) {
        self.pending.take().expect("no worker to finish");
        for tick in self.checksums.drain(..) {
            self.session.submit_checksum(tick, checksum);
        }
        self.completed = self.issued.len();
        let end = self.session.confirmed_until().0 as usize;
        self.committed
            .extend_from_slice(&self.issued[self.committed.len()..end]);
    }

    fn view(&self) -> String {
        format!(
            "{}:{}:{}:{}:{}:{}:{}:{}",
            self.sampled,
            self.session.inputs_known_until(),
            self.session.confirmed_until(),
            self.pending.map_or_else(|| "-".into(), |t| t.to_string()),
            self.completed,
            u8::from(self.session.recovering()),
            self.issued.concat(),
            self.committed.concat()
        )
    }

    fn events(&mut self, authority: ClientId) -> String {
        let mut events = String::from("events:");
        loop {
            match self.session.pop_event() {
                Ok(None) => return events,
                Ok(Some(Event::Disconnected(id))) => write!(events, "lost{},", id.0).unwrap(),
                Ok(Some(Event::Released { client, reason })) => {
                    write!(events, "{reason:?}{},", client.0).unwrap()
                }
                Ok(Some(Event::Desync {
                    tick,
                    first: (a, x),
                    second: (b, y),
                })) => write!(events, "{tick}:{}={x}:{}={y},", a.0, b.0).unwrap(),
                Ok(Some(Event::SessionEnded)) => events.push_str("end,"),
                Err(SessionFailure::AuthorityLost) => {
                    assert_eq!(
                        self.session.pop_event().unwrap_err(),
                        SessionFailure::AuthorityLost
                    );
                    assert!(self.session.pop_datagram().is_none());
                    assert!(self.session.pop_reliable(authority).is_none());
                    assert!(self.session.next_timeout().is_none());
                    events.push_str("failed,");
                    return events;
                }
                event => panic!("unexpected event: {event:?}"),
            }
        }
    }
}

// The sessions exchange their own bytes. Read the small Postcard header
// separately to compare the selected FIFO message, not just its eventual
// effect. Data records themselves are checked through the issued inputs.
fn describe(bytes: &[u8]) -> String {
    let (kind, body) = postcard::take_from_bytes::<u32>(bytes).unwrap();
    match kind {
        0 => {
            let (round, lost, stop) =
                postcard::from_bytes::<(u64, u64, Option<u32>)>(body).unwrap();
            format!("prepare:{round}:{lost}:{}", optional(stop))
        }
        1 => {
            let (round, source, end) = postcard::from_bytes::<(u64, u64, u32)>(body).unwrap();
            format!("receipt:{round}:{source}:{end}")
        }
        2 => {
            let (round, confirmed) = postcard::from_bytes::<(u64, u32)>(body).unwrap();
            format!("frozen:{round}:{confirmed}")
        }
        3 => {
            let (round, source, start, end) =
                postcard::from_bytes::<(u64, u64, u32, u32)>(body).unwrap();
            format!("fetch:{round}:{source}:{start}:{end}")
        }
        4 => {
            let ((round, source, tick), record) =
                postcard::take_from_bytes::<(u64, u64, u32)>(body).unwrap();
            assert!(!record.is_empty());
            format!("data:{round}:{source}:{tick}")
        }
        5 => {
            let (round, cutoff, local) =
                postcard::from_bytes::<(u64, u32, Option<u32>)>(body).unwrap();
            format!("commit:{round}:{cutoff}:{}", optional(local))
        }
        6 => {
            let (tick, value) = postcard::from_bytes::<(u32, u128)>(body).unwrap();
            format!("checksum:{tick}:{value}")
        }
        7 if body.is_empty() => "leave".into(),
        8 => format!("vote:{}", postcard::from_bytes::<u64>(body).unwrap()),
        9 => format!("release:{}", postcard::from_bytes::<u64>(body).unwrap()),
        _ => panic!("unexpected control kind {kind}"),
    }
}

fn optional(tick: Option<u32>) -> String {
    tick.map_or_else(|| "-".into(), |n| n.to_string())
}

type Links = BTreeMap<(ClientId, ClientId), VecDeque<Vec<u8>>>;

struct Network {
    authority: ClientId,
    games: BTreeMap<ClientId, Game>,
    now: Duration,
    datagrams: Links,
    reliable: Links,
}

impl Network {
    fn new(setup: &str) -> Self {
        let mut fields = setup.split(':');
        let authority = client(fields.next().unwrap());
        let options = Options {
            target_bytes: fields.next().unwrap().parse().unwrap(),
            checksum_interval: NonZeroU32::new(fields.next().unwrap().parse().unwrap()),
            ..Options::default()
        };
        let roster: Vec<_> = fields
            .map(|entry| {
                let (id, options) = entry.split_once('/').unwrap();
                let (depth, replay) = options.split_once('/').unwrap();
                (
                    client(id),
                    depth.parse().unwrap(),
                    NonZeroU16::new(replay.parse().unwrap()),
                )
            })
            .collect();

        let mut games = BTreeMap::new();
        for &(id, max_prediction, replay) in &roster {
            let peers = roster
                .iter()
                .map(|&(peer, _, _)| peer)
                .filter(|&peer| peer != id);
            let sync_test = replay.map_or(SyncTest::Disabled, |distance| SyncTest::Replay {
                distance,
                verify: false,
            });
            let session = Session::new(
                id,
                authority,
                peers,
                Options {
                    max_prediction,
                    sync_test,
                    ..options
                },
            )
            .unwrap();
            assert!(games.insert(id, Game::new(session)).is_none());
        }
        assert!(games.contains_key(&authority));
        Self {
            authority,
            games,
            now: Duration::ZERO,
            datagrams: Links::new(),
            reliable: Links::new(),
        }
    }

    // Drain in transport order. Omitted routes drop this burst. A retained
    // packet stays in the network even if its sender later disconnects.
    fn send<'a>(&mut self, from: ClientId, routes: impl Iterator<Item = &'a str>) {
        let mut routes = routes
            .map(|route| {
                let (mode, id) = route.split_at(1);
                assert!(matches!(mode, "+" | "=" | ">" | "~" | "?" | "*" | "!"));
                let to = client(id);
                assert!(to != from && self.games.contains_key(&to));
                (to, mode, 0, 0)
            })
            .collect::<Vec<_>>();

        while let Some(packet) = self.games.get_mut(&from).unwrap().session.pop_datagram() {
            let to = packet.destination;
            let Some((_, mode, count, inputs)) = routes.iter_mut().find(|r| r.0 == to) else {
                continue;
            };
            *count += 1;
            let (kind, _) = postcard::take_from_bytes::<u32>(&packet.bytes).unwrap();
            if matches!(kind, 0 | 4) {
                *inputs += 1;
            }
            if *mode == "!" {
                assert_eq!(kind, 1, "expected receipt");
            }
            match *mode {
                "+" | "=" | "*" => {
                    let held = self.datagrams.entry((from, to)).or_default();
                    if *mode == "=" {
                        held.clear();
                    }
                    held.push_back(packet.bytes);
                }
                "~" if *count == 1 => (),
                _ => {
                    self.games.get_mut(&to).unwrap().session.receive_datagram(
                        self.now,
                        from,
                        &packet.bytes,
                    );
                }
            }
        }
        for (to, mode, count, inputs) in routes {
            match mode {
                "?" | "*" => assert_eq!(inputs, 0, "unexpected inputs on a flush"),
                "!" => assert_eq!(count, 1, "missing or repeated receipt"),
                "~" => assert!(inputs > 1 && count == inputs, "no out-of-order suffix"),
                _ => assert!(inputs > 0, "missing input burst {from:?} to {to:?}"),
            }
        }
    }

    fn apply(&mut self, action: &str) -> Option<String> {
        let mut args = action.split(':');
        let op = args.next().unwrap();
        let id = client(args.next().unwrap());
        let game = self.games.get_mut(&id).unwrap();
        let mut observation = None;
        match op {
            "ask" => game.ask(args.next().unwrap().parse().unwrap()),
            "finish" => game.finish(args.next().unwrap().parse().unwrap()),
            "delay" => game
                .session
                .set_target_input_delay(args.next().unwrap().parse().unwrap())
                .unwrap(),
            "kick" => game.session.kick(client(args.next().unwrap())).unwrap(),
            "leave" => game.session.leave(),
            "lost" => game.session.connection_lost(client(args.next().unwrap())),
            "timer" => {
                let now = Duration::from_millis(args.next().unwrap().parse().unwrap());
                assert!(now >= self.now);
                self.now = now;
                game.session.handle_timeout(now);
            }
            "send" => self.send(id, args.by_ref()),
            "packet" | "drain" => {
                let to = client(args.next().unwrap());
                let packets = self.datagrams.get_mut(&(id, to)).expect("missing datagram");
                assert!(!packets.is_empty());
                let count = if op == "drain" { packets.len() } else { 1 };
                for bytes in packets.drain(..count) {
                    self.games
                        .get_mut(&to)
                        .unwrap()
                        .session
                        .receive_datagram(self.now, id, &bytes);
                }
            }
            "pop" | "take" => {
                let to = client(args.next().unwrap());
                let bytes = game
                    .session
                    .pop_reliable(to)
                    .expect("missing reliable message");
                if op == "take" {
                    observation = Some(describe(&bytes));
                }
                self.reliable.entry((id, to)).or_default().push_back(bytes);
            }
            "receive" => {
                let to = client(args.next().unwrap());
                let bytes = self
                    .reliable
                    .get_mut(&(id, to))
                    .unwrap()
                    .pop_front()
                    .expect("empty reliable link");
                self.games
                    .get_mut(&to)
                    .unwrap()
                    .session
                    .receive_reliable(id, &bytes);
            }
            "empty" => assert!(
                game.session
                    .pop_reliable(client(args.next().unwrap()))
                    .is_none(),
                "unexpected reliable message"
            ),
            "quiet" => assert!(game.session.pop_datagram().is_none(), "unexpected datagram"),
            "unacked" => {
                observation = Some(
                    game.session
                        .network_stats(client(args.next().unwrap()))
                        .unwrap()
                        .unacked_inputs
                        .to_string(),
                )
            }
            "view" => observation = Some(game.view()),
            "events" => observation = Some(game.events(self.authority)),
            _ => panic!("unknown action {action}"),
        }
        assert!(args.next().is_none(), "extra argument in {action}");
        observation
    }
}

fn client(field: &str) -> ClientId {
    ClientId(field.parse().unwrap())
}

fn replay(path: &str, script: &str, expected: &str) {
    let mut commands = script.split_whitespace();
    let mut network = Network::new(commands.next().unwrap());
    let mut observations = vec![];
    for (i, command) in commands.enumerate() {
        let result =
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| network.apply(command)))
                .unwrap_or_else(|_| panic!("action {} ({command}) failed on path {path}", i + 1));
        for game in network.games.values() {
            assert_eq!(game.session.next_tick().0 as usize, game.issued.len());
        }
        if let Some(actual) = result {
            observations.push((i + 1, command, actual));
        }
    }

    assert!(!observations.is_empty());
    let mut expected = expected.split_whitespace();
    for (i, command, actual) in observations {
        assert_eq!(
            Some(actual.as_str()),
            expected.next(),
            "unexpected observations on path {path} at action {i} ({command})"
        );
    }
    assert!(
        expected.next().is_none(),
        "missing observations on path {path}"
    );
}

// A named row can be replaced by a different, internally consistent test.
// Pin the reviewed multiset of actions AND observations, excluding labels,
// whitespace and file order. FNV-1a is a stable change detector, not a MAC.
fn fingerprint(bytes: impl Iterator<Item = u8>) -> u128 {
    bytes.fold(0x6c62272e07bb014262b821756295c58d, |hash, byte| {
        (hash ^ u128::from(byte)).wrapping_mul(0x1000000000000000000013b)
    })
}

fn obligation(script: &str, expected: &str) -> u128 {
    let tokens = script
        .split_whitespace()
        .chain(["|"])
        .chain(expected.split_whitespace());
    fingerprint(tokens.flat_map(|token| token.bytes().chain([0])))
}

#[test]
fn compare_session_histories() {
    let Some(path) = env::var_os("GGRSX_TRACES") else {
        // B confirms the press before the loss. A must recover it.
        replay(
            "unequal delivery",
            "0:1200:0:0/1/0:1/1/0:2/8/0
             ask:2:1 finish:2:0 send:2:+0:+1
             ask:2:3 finish:2:0 send:2:+0:+1
             ask:2:5 finish:2:0 send:2:+0:+1
             ask:2:7 finish:2:0 send:2:+0:+1
             ask:2:9 finish:2:0 send:2:+0:+1
             ask:2:11 finish:2:0 send:2:+0:+1
             ask:0:1 send:0:=1 finish:0:0 packet:2:1 packet:0:1 send:1
             ask:1:1 send:1:=0 finish:1:0 packet:1:0 send:0
             lost:0:2 pop:0:1 receive:0:1 ask:0:1 ask:1:1
             pop:1:0 receive:1:0 pop:1:0 receive:1:0 pop:0:1 receive:0:1
             pop:1:0 receive:1:0 pop:0:1 receive:0:1 events:0 events:1
             ask:0:1 send:0:=1 finish:0:0 packet:0:1 ask:1:1 finish:1:0 view:0 view:1",
            "events:lost2, events:lost2,
             2:1:1:-:2:0:0=1,1=1,2=1,;0=1,1=0,L2,;:0=1,1=1,2=1,;
             2:2:2:-:2:0:0=1,1=1,2=1,;0=1,1=1,L2,;:0=1,1=1,2=1,;0=1,1=1,L2,;",
        );
        return;
    };

    let mut paths = HashSet::new();
    let mut scripts = HashSet::new();
    let mut obligations = Vec::new();
    for line in BufReader::new(File::open(path).unwrap()).lines() {
        let line = line.unwrap();
        let (path, trace) = line.trim().split_once(char::is_whitespace).unwrap();
        assert!(paths.insert(path.to_owned()), "duplicate path {path}");
        let (script, expected) = trace.split_once('|').unwrap();
        replay(path, script, expected);
        obligations.push(obligation(script, expected));

        // Some prefix witnesses also occur in the graph. Count distinct
        // schedules without retaining hundreds of megabytes of text.
        let mut hash = DefaultHasher::new();
        for token in script.split_whitespace() {
            token.hash(&mut hash);
        }
        scripts.insert(hash.finish());
    }
    assert_eq!(paths.len(), 335_137, "incomplete graph");
    assert_eq!(scripts.len(), 335_118, "missing executable schedules");
    obligations.sort_unstable();
    let manifest = fingerprint(obligations.into_iter().flat_map(u128::to_le_bytes));
    assert_eq!(
        manifest, 0xd68177c6cc2d27e9bd9e3e517a655f99_u128,
        "review the changed trace obligations: {manifest:032x}"
    );
    println!(
        "Compared {} distinct paths ({} distinct scripts)",
        paths.len(),
        scripts.len()
    );
}

#[test]
fn authority_ends_play_before_releasing_the_guest() {
    replay(
        "authority shutdown",
        "0:1200:0:0/8/0:1/8/0 kick:0:1 ask:0:1 send:0:>1 leave:0
         pop:0:1 receive:0:1 events:0 events:1 finish:0:0 ask:0:1 ask:1:1 view:0 view:1",
        "events:end, events:end, 1:0:0:-:1:0:0=1,1=0,;: 0:0:0:-:0:0::",
    );
}
