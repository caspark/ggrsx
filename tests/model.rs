//! Replay the paths from verification/Search.lean through the public API.
//! Without a trace file, check recovery from unequal input delivery.

use ggrsx::{ClientId, Event, Input, MembershipChange, Options, Session, SessionFailure, Tick};
use serde::{Deserialize, Serialize};
use std::{env, fs, time::Duration};

const A: ClientId = ClientId(0);
const B: ClientId = ClientId(1);
const C: ClientId = ClientId(2);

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

struct Observer {
    id: ClientId,
    session: Session<Button>,
    sampled: u32,
    pending: Option<Tick>,
    completed: u32,
    issued: Vec<String>,
    committed: Vec<String>,
    departed: bool,
    stopped: bool,
    inputs: Option<Vec<u8>>,
    third: usize,
}

impl Observer {
    fn new(id: ClientId, peer: ClientId, max_prediction: u32) -> Self {
        let options = Options {
            max_prediction,
            ..Options::default()
        };
        Self {
            id,
            session: Session::new(id, A, [peer, C], options).unwrap(),
            sampled: 0,
            pending: None,
            completed: 0,
            issued: vec![],
            committed: vec![],
            departed: false,
            stopped: false,
            inputs: None,
            third: 0,
        }
    }

    fn ask(&mut self, peer: ClientId) {
        assert!(self.pending.is_none());
        let work = self
            .session
            .advance_tick(|| {
                self.sampled += 1;
                Button(1)
            })
            .unwrap();

        if let Some(batch) = work {
            assert!(!batch.steps.is_empty());
            assert!(
                batch.start.0 <= self.completed
                    && self.completed - batch.start.0 <= self.session.options().max_prediction
            );
            assert!(batch.start.0 as usize >= self.committed.len());
            self.pending = Some(batch.start);
            self.issued.truncate(batch.start.0 as usize);
            for step in batch.steps {
                let entries = step.inputs.clients;
                assert_eq!(entries[0].client, A);
                assert_eq!(entries[1].client, B);
                assert_eq!(entries[self.id.0 as usize].input.0, 1);
                let press = entries[peer.0 as usize].input.0;
                let third = match &entries[2..] {
                    [] => "-".to_owned(),
                    [c] if c.client == C => c.input.0.to_string(),
                    _ => panic!("unexpected roster"),
                };
                let left = match &step.inputs.membership_changes[..] {
                    [] => 0,
                    [MembershipChange::Left(C)] => 1,
                    _ => panic!("unexpected departure"),
                };
                self.issued.push(format!("{press}{third}{left},"));
                assert_eq!(step.snapshot_tick.0 as usize, self.issued.len());
            }
        }
    }

    fn apply(&mut self, code: u8, peer: &mut Self, third: &[Vec<u8>]) {
        match code {
            b'a' => self.ask(peer.id),
            b'f' => {
                self.pending.take().expect("no worker to finish");
                self.completed = self.issued.len() as u32;
                let end = self.session.confirmed_until().0 as usize;
                self.committed
                    .extend_from_slice(&self.issued[self.committed.len()..end]);
            }
            b'p' => self.session.receive_datagram(
                Duration::ZERO,
                peer.id,
                peer.inputs.as_ref().unwrap(),
            ),
            b'c' => {
                self.session
                    .receive_datagram(Duration::ZERO, C, &third[self.third]);
                self.third += 1;
            }
            b'd' => self.session.connection_lost(C),
            b'x' => self.session.connection_lost(A),
            b'r' => {
                let bytes = peer
                    .session
                    .pop_reliable(self.id)
                    .expect("missing reliable message");
                self.session.receive_reliable(peer.id, &bytes);
            }
            _ => panic!("unknown model action"),
        }

        assert_eq!(self.session.next_tick().0 as usize, self.issued.len());

        match self.session.pop_event() {
            Ok(None) => {}
            Ok(Some(Event::Disconnected(C))) => {
                assert!(!self.departed);
                self.departed = true;
                assert!(self.session.pop_event().unwrap().is_none());
            }
            Err(SessionFailure::AuthorityLost) => {
                self.stopped = true;
                assert_eq!(
                    self.session.pop_event().unwrap_err(),
                    SessionFailure::AuthorityLost
                );
                assert!(self.session.pop_datagram().is_none());
                assert!(self.session.pop_reliable(A).is_none());
                assert!(self.session.next_timeout().is_none());
            }
            event => panic!("unexpected event: {event:?}"),
        }

        // Without timers or checksums, only a fresh sample sends input.
        // The tiny button records fit into a single datagram.
        while let Some(packet) = self.session.pop_datagram() {
            if packet.destination == peer.id && code == b'a' {
                self.inputs = Some(packet.bytes);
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
            self.issued.concat(),
            self.committed.concat(),
            u8::from(self.session.recovering())
        )
    }
}

#[test]
fn compare_session_histories() {
    // C sends distinct presses up front. Deliver them separately to A and B.
    let mut c = Session::new(C, A, [A, B], Options::default()).unwrap();
    let mut third = [vec![], vec![]];
    for tick in 0..6 {
        c.advance_tick(|| Button(2 * tick + 1)).unwrap().unwrap();
        while let Some(packet) = c.pop_datagram() {
            third[packet.destination.0 as usize].push(packet.bytes);
        }
    }

    let Some(path) = env::var_os("GGRSX_TRACES") else {
        // B confirms C's first press before it hears about C leaving.
        // A must recover that press before it can remove C at tick one.
        let (a, b) = replay("afCPAFpdRaArrRrRafPAF", &third);
        assert_eq!(a.committed, ["110,"]);
        assert_eq!(b.committed, ["110,", "1-1,"]);
        return;
    };

    let traces = fs::read_to_string(path).unwrap();
    let mut paths = std::collections::HashSet::new();
    for line in traces.lines() {
        let (path, expected) = line.split_once(' ').unwrap();
        assert!(paths.insert(path), "duplicate path {path}");
        if let Some(n) = path.strip_prefix("@plans-") {
            assert_eq!(planned(Some(n.parse().unwrap())), expected, "{path}");
            continue;
        }
        if path == "@target-last" {
            assert_eq!(target_last(), expected, "{path}");
            continue;
        }
        if path == "@vote-during-recovery" {
            assert_eq!(vote_during_recovery(), expected, "{path}");
            continue;
        }
        if path == "@overlap" {
            assert_eq!(planned(None), expected);
            continue;
        }
        if path == "@checksums" {
            assert_eq!(checksum_backlog(), expected);
            continue;
        }
        if path == "@two" || path == "@two-reversed" {
            assert_eq!(
                two_streams(path == "@two"),
                expected,
                "simultaneous repairs: {path}"
            );
            continue;
        }
        if path == "@late-report" || path == "@late-data" {
            assert_eq!(
                late_reply(path == "@late-data"),
                expected,
                "stale reply: {path}"
            );
            continue;
        }
        if path == "@window" || path == "@window-reversed" {
            assert_eq!(
                full_window(path == "@window"),
                expected,
                "delay fill: {path}"
            );
            continue;
        }
        if matches!(
            path,
            "@before" | "@after" | "@competing-before" | "@competing-after"
        ) {
            assert_eq!(
                interruption(path.ends_with("after"), path.starts_with("@competing")),
                expected,
                "interrupted transfer: {path}"
            );
            continue;
        }
        let (a, b) = replay(path, &third);
        assert_eq!(
            format!(
                "{} {}:{}",
                a.observation(),
                b.observation(),
                u8::from(b.stopped)
            ),
            expected,
            "unexpected observations on path {path}"
        );
    }
    assert_eq!(paths.len(), 335_125, "incomplete graph");
    println!("Compared {} distinct paths", paths.len());
}

fn replay(path: &str, third: &[Vec<Vec<u8>>; 2]) -> (Observer, Observer) {
    let (depth, steps) = match path.as_bytes()[0] {
        b'0' => (1, &path[1..]),
        b'1' | b'2' => (8, &path[1..]),
        _ => (1, path),
    };
    let mut a = Observer::new(A, B, depth);
    let mut b = Observer::new(B, A, depth);

    for code in steps.bytes() {
        if code.is_ascii_uppercase() {
            b.apply(code.to_ascii_lowercase(), &mut a, &third[1]);
        } else {
            a.apply(code, &mut b, &third[0]);
        }
    }
    (a, b)
}

const D: ClientId = ClientId(2);
const H: ClientId = ClientId(3);

fn four_clients() -> [Session<Button>; 4] {
    let ids = [A, B, D, H];
    ids.map(|id| {
        Session::new(
            id,
            A,
            ids.into_iter().filter(|&i| i != id),
            Options::default(),
        )
        .unwrap()
    })
}

// Each game gets the peer's input. Only one has both lost streams.
fn two_streams(authority_behind: bool) -> String {
    let (behind, donor) = if authority_behind { (A, B) } else { (B, A) };
    let mut sessions = four_clients();
    for sender in [behind, D, H, donor] {
        let session = &mut sessions[sender.0 as usize];
        session
            .advance_tick(|| Button(sender.0 as u8 + 1))
            .unwrap()
            .unwrap();

        while let Some(packet) = sessions[sender.0 as usize].pop_datagram() {
            if packet.destination == donor || sender == donor && packet.destination == behind {
                sessions[packet.destination.0 as usize].receive_datagram(
                    Duration::ZERO,
                    sender,
                    &packet.bytes,
                );
            }
        }
    }
    assert_eq!(sessions[behind.0 as usize].confirmed_until(), Tick(0));
    assert_eq!(sessions[donor.0 as usize].confirmed_until(), Tick(1));
    let [mut a, mut b, _, _] = sessions;

    a.connection_lost(D);
    a.connection_lost(H);
    deliver(&mut a, A, &mut b, B);
    deliver(&mut a, A, &mut b, B);
    freeze(&mut a);
    freeze(&mut b);
    for _ in 0..3 {
        deliver(&mut b, B, &mut a, A);
    }

    // Only an upload requires explicit fetch requests.
    if authority_behind {
        for _ in 0..2 {
            deliver(&mut a, A, &mut b, B);
        }
    }

    let (source, recipient) = if authority_behind {
        (&mut b, &mut a)
    } else {
        (&mut a, &mut b)
    };
    deliver(source, donor, recipient, behind);
    let first = recipient.inputs_known_until();
    assert!(recipient.recovering());

    deliver(source, donor, recipient, behind);
    let second = recipient.inputs_known_until();
    assert_eq!(recipient.confirmed_until(), Tick(0));
    assert!(!a.recovering() && b.recovering());
    deliver(&mut a, A, &mut b, B);

    let mut cutoff = None;
    for (id, game) in [(A, &mut a), (B, &mut b)] {
        let batch = game
            .advance_tick(|| Button(id.0 as u8 + 1))
            .unwrap()
            .unwrap();
        assert_eq!(batch.start, Tick(if id == behind { 0 } else { 1 }));
        if id == behind {
            let restored = &batch.steps[0].inputs;
            assert!(restored.membership_changes.is_empty());
            assert_eq!(
                restored
                    .clients
                    .iter()
                    .map(|v| (v.client, v.input.0))
                    .collect::<Vec<_>>(),
                [(A, 1), (B, 2), (D, 3), (H, 4)]
            );
        }

        let last = batch.steps.last().unwrap();
        assert_eq!(
            *cutoff.get_or_insert(last.snapshot_tick.0 - 1),
            last.snapshot_tick.0 - 1
        );
        let removed = &last.inputs;
        assert_eq!(
            removed.membership_changes,
            [MembershipChange::Left(D), MembershipChange::Left(H)]
        );
        assert_eq!(
            removed.clients.iter().map(|v| v.client).collect::<Vec<_>>(),
            [A, B]
        );
        assert_eq!(game.confirmed_until(), Tick(1));
        assert_eq!(game.next_tick(), Tick(2));
    }
    format!("{first}:{second}:{}", cutoff.unwrap())
}

// A new preparation can overtake B's upload because each direction has
// its own FIFO. Old replies must neither apply to the new round nor end play.
fn late_reply(data: bool) -> String {
    let mut sessions = four_clients();
    for sender in [A, D, H, B] {
        sessions[sender.0 as usize]
            .advance_tick(|| Button(1))
            .unwrap()
            .unwrap();
        while let Some(packet) = sessions[sender.0 as usize].pop_datagram() {
            if sender != D || (data && packet.destination == B) {
                sessions[packet.destination.0 as usize].receive_datagram(
                    Duration::ZERO,
                    sender,
                    &packet.bytes,
                );
            }
        }
    }
    let [mut a, mut b, _, mut h] = sessions;
    a.connection_lost(D);
    deliver(&mut a, A, &mut b, B);
    freeze(&mut b);
    freeze(&mut a);
    if data {
        deliver(&mut a, A, &mut h, H);
        freeze(&mut h);
        for _ in 0..2 {
            deliver(&mut b, B, &mut a, A);
        }
        for _ in 0..2 {
            deliver(&mut h, H, &mut a, A);
        }
        deliver(&mut a, A, &mut b, B);
    }

    let old: Vec<_> = std::iter::from_fn(|| b.pop_reliable(A)).collect();
    assert_eq!(old.len(), if data { 1 } else { 2 });
    a.connection_lost(H);
    deliver(&mut a, A, &mut b, B);
    freeze(&mut a);
    freeze(&mut b);
    for message in old {
        a.receive_reliable(B, &message);
        assert!(a.pop_event().unwrap().is_none());
        assert!(a.recovering());
    }
    let known = a.inputs_known_until();

    while let Some(bytes) = b.pop_reliable(A) {
        a.receive_reliable(B, &bytes);
    }
    if data {
        deliver(&mut a, A, &mut b, B);
        deliver(&mut b, B, &mut a, A);
    }
    deliver(&mut a, A, &mut b, B);
    let mut cutoff = None;
    for game in [&mut a, &mut b] {
        assert!(!game.recovering());
        let batch = game.advance_tick(|| Button(1)).unwrap().unwrap();
        let step = batch
            .steps
            .iter()
            .find(|step| !step.inputs.membership_changes.is_empty())
            .unwrap();
        assert_eq!(
            step.inputs.membership_changes,
            [MembershipChange::Left(D), MembershipChange::Left(H)]
        );
        let tick = step.snapshot_tick.0 - 1;
        assert_eq!(*cutoff.get_or_insert(tick), tick);
    }
    format!("{known}:{}", cutoff.unwrap())
}

// A fourth machine, H, is the only holder of D's two presses. It loses
// its connection either during upload or while B is receiving the repair.
fn interruption(after_commit: bool, competing: bool) -> String {
    let mut sessions = four_clients();
    for tick in 0..2 {
        for sender in [A, B, D, H] {
            let value = if sender == D { 2 * tick + 1 } else { 1 };
            sessions[sender.0 as usize]
                .advance_tick(|| Button(value))
                .unwrap()
                .unwrap();
            while let Some(packet) = sessions[sender.0 as usize].pop_datagram() {
                if sender != D
                    || packet.destination == H
                    || (competing && tick == 0 && packet.destination == B)
                {
                    sessions[packet.destination.0 as usize].receive_datagram(
                        Duration::ZERO,
                        sender,
                        &packet.bytes,
                    );
                }
            }
        }
    }
    let [mut a, mut b, _, mut h] = sessions;
    assert_eq!(
        [
            a.confirmed_until(),
            b.confirmed_until(),
            h.confirmed_until()
        ],
        [Tick(0), Tick(u32::from(competing)), Tick(2)]
    );
    a.connection_lost(D);
    deliver(&mut a, A, &mut b, B);
    deliver(&mut a, A, &mut h, H);
    freeze(&mut a);
    freeze(&mut b);
    freeze(&mut h);
    for _ in 0..2 {
        deliver(&mut b, B, &mut a, A);
    }
    for _ in 0..2 {
        deliver(&mut h, H, &mut a, A);
    }
    deliver(&mut a, A, &mut h, H);
    let snapshot = |a: &Session<Button>, b: &Session<Button>| {
        format!("{}{}", a.inputs_known_until(), b.inputs_known_until())
    };
    deliver(&mut h, H, &mut a, A);
    let mut observed = vec![snapshot(&a, &b)];
    // B reports first, and may have D's first press. H is still the
    // only donor that can supply the entire range. Its final upload
    // commits D's departure synchronously unless H has already gone.
    let tail = h.pop_reliable(A).unwrap();
    if after_commit {
        a.receive_reliable(H, &tail);
        observed.push(snapshot(&a, &b));
        assert!(!a.recovering() && b.recovering());
        if !competing {
            deliver(&mut a, A, &mut b, B);
            observed.push(snapshot(&a, &b));
        }
    }
    a.connection_lost(H);
    if !after_commit {
        a.receive_reliable(H, &tail);
    }
    observed.push(snapshot(&a, &b));
    if after_commit {
        for _ in 0..2 {
            deliver(&mut a, A, &mut b, B);
            observed.push(snapshot(&a, &b));
        }
        assert!(!b.recovering());
    }
    deliver(&mut a, A, &mut b, B);
    freeze(&mut a);
    freeze(&mut b);
    while let Some(bytes) = b.pop_reliable(A) {
        a.receive_reliable(B, &bytes);
    }
    deliver(&mut a, A, &mut b, B);
    observed.push(snapshot(&a, &b));

    let mut cutoffs = [None, None];
    for (game, start) in [(&mut a, 0), (&mut b, u32::from(competing))] {
        assert!(!game.recovering());
        let batch = game.advance_tick(|| Button(1)).unwrap().unwrap();
        assert_eq!(batch.start, Tick(start));
        assert_eq!(batch.steps.len(), 3 - start as usize);
        assert_eq!(game.confirmed_until(), Tick(2));
        let mut local = [None, None];
        for step in &batch.steps {
            let tick = step.snapshot_tick.0 as usize - 1;
            for &MembershipChange::Left(id) in &step.inputs.membership_changes {
                let index = if id == D {
                    0
                } else {
                    assert_eq!(id, H);
                    1
                };
                assert!(local[index].replace(tick).is_none());
            }
            assert_eq!(
                step.inputs
                    .clients
                    .iter()
                    .find(|v| v.client == H)
                    .map(|v| v.input.0),
                (tick < usize::from(competing)).then_some(1)
            );
            let d = step.inputs.clients.iter().find(|v| v.client == D);
            if local[0].is_some() {
                assert!(d.is_none());
            } else {
                assert_eq!(d.unwrap().input.0 as usize, 2 * tick + 1);
            }
        }
        if cutoffs[0].is_some() {
            assert_eq!(local, cutoffs);
        }
        cutoffs = local;
    }
    observed.push(format!("{}{}", cutoffs[0].unwrap(), cutoffs[1].unwrap()));
    observed.join(",")
}

fn deliver(
    from: &mut Session<Button>,
    sender: ClientId,
    to: &mut Session<Button>,
    receiver: ClientId,
) {
    let bytes = from
        .pop_reliable(receiver)
        .expect("missing recovery message");
    to.receive_reliable(sender, &bytes);
}

fn freeze(game: &mut Session<Button>) {
    assert!(game.recovering());
    assert!(
        game.advance_tick(|| panic!("sampled during recovery"))
            .unwrap()
            .is_none()
    );
}

fn full_window(authority_behind: bool) -> String {
    let (behind, donor) = if authority_behind { (A, B) } else { (B, A) };
    let ids = [A, B, C];
    let options = Options {
        max_prediction: 127,
        ..Options::default()
    };
    let mut games =
        ids.map(|id| Session::new(id, A, ids.into_iter().filter(|&i| i != id), options).unwrap());

    // Return only one acknowledgment. Either missing acknowledgment
    // must prevent sampling the delay fill and sending new packets.
    games[2].advance_tick(|| Button(1)).unwrap().unwrap();
    while let Some(packet) = games[2].pop_datagram() {
        games[packet.destination.0 as usize].receive_datagram(Duration::ZERO, C, &packet.bytes);
    }

    let ack = games[donor.0 as usize].pop_datagram().unwrap();
    games[2].receive_datagram(Duration::ZERO, donor, &ack.bytes);
    games[2].set_target_input_delay(127).unwrap();
    assert!(
        games[2]
            .advance_tick(|| panic!("sampled before the slow receipt"))
            .unwrap()
            .is_none()
    );
    assert!(games[2].pop_datagram().is_none());
    let before = [A, B].map(|id| games[2].network_stats(id).unwrap().unacked_inputs);

    let late = games[behind.0 as usize].pop_datagram().unwrap();
    games[2].receive_datagram(Duration::ZERO, behind, &late.bytes);

    // Keep the first press as the decoding basis. Send the 127 padded
    // records and the new press only to the donor.
    for tick in 0..=128 {
        for sender in [C, behind, donor] {
            if sender == C && tick != 1 {
                continue;
            }
            games[sender.0 as usize]
                .advance_tick(|| Button(if sender == C { 9 } else { 1 }))
                .unwrap();
            while let Some(packet) = games[sender.0 as usize].pop_datagram() {
                if sender != C || packet.destination != behind {
                    games[packet.destination.0 as usize].receive_datagram(
                        Duration::ZERO,
                        sender,
                        &packet.bytes,
                    );
                }
            }
        }

        // Deliver C's receipts for the first input in both directions.
        if tick == 0 {
            while let Some(packet) = games[2].pop_datagram() {
                games[packet.destination.0 as usize].receive_datagram(
                    Duration::ZERO,
                    C,
                    &packet.bytes,
                );
            }
        }
    }

    // C may still have corrections to issue, but cannot collect input 129.
    games[2]
        .advance_tick(|| panic!("sampled beyond W"))
        .unwrap();
    assert_eq!(games[2].next_tick(), Tick(2));
    let observed = format!(
        "{}:{}:{}:{}:{}",
        before[0],
        before[1],
        games[behind.0 as usize].inputs_known_until(),
        games[donor.0 as usize].confirmed_until(),
        games[2].network_stats(behind).unwrap().unacked_inputs
    );
    let [mut a, mut b, _] = games;

    a.connection_lost(C);
    deliver(&mut a, A, &mut b, B);
    freeze(&mut a);
    freeze(&mut b);
    for _ in 0..2 {
        deliver(&mut b, B, &mut a, A);
    }
    if authority_behind {
        deliver(&mut a, A, &mut b, B);
    }

    let (source, recipient) = if authority_behind {
        (&mut b, &mut a)
    } else {
        (&mut a, &mut b)
    };
    for n in 2..=129 {
        deliver(source, donor, recipient, behind);
        assert_eq!(recipient.inputs_known_until(), Tick(n));
        assert_eq!(recipient.confirmed_until(), Tick(1));
    }
    deliver(&mut a, A, &mut b, B);
    assert!(!a.recovering() && !b.recovering());

    let recipient = if authority_behind { &mut a } else { &mut b };
    let batch = recipient
        .advance_tick(|| panic!("resampled stalled input"))
        .unwrap()
        .unwrap();
    assert_eq!(batch.start, Tick(1));
    assert_eq!(batch.steps.len(), 128);
    for step in batch.steps {
        let input = &step.inputs.clients[2];
        assert_eq!(input.client, C);
        assert_eq!(
            input.input.0,
            if step.snapshot_tick == Tick(129) {
                9
            } else {
                7
            }
        );
    }
    assert_eq!(recipient.confirmed_until(), Tick(129));
    observed
}

// D is kicked on authority input 0. It supplies exactly two inputs, even
// when it stays connected and simulates through the fourth tick.
fn pending_kick(delay_instruction: bool) -> ([Session<Button>; 4], Vec<Vec<u8>>, u32) {
    let mut games = four_clients();
    games[0].kick(D).unwrap();
    let mut delayed = vec![];
    let mut supplied = 0;
    let ticks = if delay_instruction { 2 } else { 4 };
    for tick in 0..ticks {
        for id in [D, H, B, A] {
            let index = id.0 as usize;
            games[index]
                .advance_tick(|| {
                    if id == D {
                        assert!(tick < 2);
                        supplied += 1;
                    }
                    Button(tick + 1)
                })
                .unwrap()
                .unwrap();
            while let Some(packet) = games[index].pop_datagram() {
                if delay_instruction && id == A && packet.destination == D {
                    delayed.push(packet.bytes);
                } else {
                    games[packet.destination.0 as usize].receive_datagram(
                        Duration::ZERO,
                        id,
                        &packet.bytes,
                    );
                }
            }
        }
    }
    (games, delayed, supplied)
}

fn kick_notices(game: &mut Session<Button>) -> String {
    let mut notices = String::new();
    while let Some(event) = game.pop_event().unwrap() {
        notices.push(match event {
            Event::Disconnected(H) => 'H',
            Event::Released {
                client: D,
                reason: ggrsx::Departure::Kicked,
            } => 'D',
            other => panic!("unexpected event during kick: {other:?}"),
        });
    }
    notices
}

fn target_last() -> String {
    let ([mut a, mut b, mut d, mut h], delayed, supplied) = pending_kick(true);
    assert_eq!(supplied, 2);
    deliver(&mut b, B, &mut a, A);
    deliver(&mut h, H, &mut a, A);
    assert!(d.pop_reliable(A).is_none());
    let waiting = kick_notices(&mut a);
    assert!(
        a.pop_reliable(D).is_none(),
        "release before D received the kick"
    );

    for bytes in delayed {
        d.receive_datagram(Duration::ZERO, A, &bytes);
    }
    let informed = kick_notices(&mut a);
    assert!(a.pop_reliable(D).is_none(), "release before D voted");
    deliver(&mut d, D, &mut a, A);
    let voted = kick_notices(&mut a);
    assert_eq!(voted, "D");
    for (guest, id) in [(&mut d, D), (&mut b, B), (&mut h, H)] {
        deliver(&mut a, A, guest, id);
        assert_eq!(kick_notices(guest), "D");
    }
    format!("{}:{}:{}", waiting.len(), informed.len(), voted.len())
}

fn vote_during_recovery() -> String {
    let ([mut a, mut b, mut d, mut h], _, supplied) = pending_kick(false);
    deliver(&mut d, D, &mut a, A);
    deliver(&mut h, H, &mut a, A);
    let late = b.pop_reliable(A).unwrap();
    assert!(kick_notices(&mut a).is_empty());
    a.connection_lost(H);
    deliver(&mut a, A, &mut b, B);
    deliver(&mut a, A, &mut d, D);
    a.receive_reliable(B, &late);
    let early = kick_notices(&mut a);
    assert!(a.pop_reliable(D).is_none(), "release during recovery");
    for game in [&mut a, &mut b, &mut d] {
        freeze(game);
    }

    let frozen = format!(
        "{}:{}:{}:{}",
        a.confirmed_until(),
        b.confirmed_until(),
        d.confirmed_until(),
        supplied
    );

    // Each survivor reports one receipt, then its frozen confirmation.
    // The last report commits synchronously, before either installation.
    deliver(&mut b, B, &mut a, A);
    deliver(&mut b, B, &mut a, A);
    deliver(&mut d, D, &mut a, A);
    assert!(a.recovering() && kick_notices(&mut a).is_empty());
    assert!(a.pop_reliable(B).is_none() && a.pop_reliable(D).is_none());
    deliver(&mut d, D, &mut a, A);
    assert!(!a.recovering() && b.recovering() && d.recovering());
    let authority = kick_notices(&mut a);

    let mut guests = vec![];
    for (guest, id) in [(&mut b, B), (&mut d, D)] {
        assert!(guest.recovering());
        deliver(&mut a, A, guest, id);
        let mut notices = kick_notices(guest);
        assert!(!guest.recovering());
        assert_eq!(notices, "H", "commit must precede release for {id:?}");
        deliver(&mut a, A, guest, id);
        notices.push_str(&kick_notices(guest));
        guests.push(notices);
    }

    assert!(
        d.advance_tick(|| panic!("sampled after release"))
            .unwrap()
            .is_none()
    );

    let mut cutoff = None;
    for game in [&mut a, &mut b] {
        let batch = game.advance_tick(|| Button(5)).unwrap().unwrap();
        let final_step = batch.steps.last().unwrap();
        assert_eq!(
            final_step.inputs.membership_changes,
            [MembershipChange::Left(H)]
        );
        assert_eq!(
            final_step
                .inputs
                .clients
                .iter()
                .map(|v| v.client)
                .collect::<Vec<_>>(),
            [A, B]
        );
        let tick = final_step.snapshot_tick.0 - 1;
        assert_eq!(*cutoff.get_or_insert(tick), tick);
    }
    format!(
        "{frozen}:{}:{authority}:{}:{}",
        early.len(),
        guests.join(":"),
        cutoff.unwrap()
    )
}

// A assigns D’s leave request to input zero and H’s kick to input one.
// Track the affected frames on A and B, including speculative versions.
fn planned(loss: Option<u32>) -> String {
    let mut sessions = four_clients();
    sessions[2].leave();
    let request = sessions[2].pop_reliable(A).unwrap();
    sessions[0].receive_reliable(D, &request);
    sessions[0].kick(H).unwrap();

    let mut histories: [Vec<String>; 2] = [vec![], vec![]];
    let mut delayed: Vec<Vec<u8>> = vec![];
    let freeze_at = loss.map(|n| n.max(2));
    for tick in 0..5 {
        if freeze_at == Some(tick) {
            recover_plans(&mut sessions, loss.unwrap(), &mut delayed);
        }
        for sender in if loss.is_some() {
            [D, H, B, A]
        } else {
            [D, H, A, B]
        } {
            if (loss.is_some_and(|n| tick >= n) || loss.is_none() && tick > 3)
                && (sender == D || sender == H)
            {
                continue;
            }
            let previous = sessions[sender.0 as usize].confirmed_until();
            let batch = sessions[sender.0 as usize]
                .advance_tick(|| {
                    assert!(
                        !(sender == D && tick >= 2 || sender == H && tick >= 3),
                        "sampled after planned removal"
                    );
                    Button(sender.0 as u8 + 1 + 4 * tick as u8)
                })
                .unwrap()
                .unwrap();
            if sender == A || sender == B {
                assert!(batch.start >= previous);
                if freeze_at == Some(tick) {
                    assert_eq!(
                        batch.start,
                        if sender == B {
                            Tick(0)
                        } else {
                            Tick(loss.unwrap())
                        }
                    );
                }
                if loss.is_none() && tick == 4 && sender == B {
                    assert_eq!(batch.start, Tick(1));
                }
                let frames = &mut histories[sender.0 as usize];
                frames.truncate(batch.start.0 as usize);
                for step in batch.steps {
                    assert_eq!(step.snapshot_tick.0 as usize, frames.len() + 1);
                    let mut text = String::new();
                    let mut expected = vec![];
                    for id in [D, H] {
                        let input = step.inputs.clients.iter().find(|v| v.client == id);
                        if step
                            .inputs
                            .membership_changes
                            .contains(&MembershipChange::Left(id))
                        {
                            assert!(input.is_none());
                            expected.push(MembershipChange::Left(id));
                            text.push('L');
                        } else if let Some(v) = input {
                            text.push(if v.input.0 == id.0 as u8 + 1 + 4 * frames.len() as u8 {
                                '+'
                            } else {
                                '?'
                            });
                        } else {
                            text.push('-');
                        }
                    }
                    assert_eq!(step.inputs.membership_changes, expected);
                    frames.push(text);
                }
            }
            while let Some(packet) = sessions[sender.0 as usize].pop_datagram() {
                // A confirms the longest prefix. B may have missed both
                // decisions and must recover the lost streams without them.
                if loss.is_some() && packet.destination == B && (sender == D || sender == H) {
                    continue;
                }
                let late_plan = sender == A
                    && freeze_at.is_some_and(|end| tick < end)
                    && !(loss == Some(3) && tick == 0);
                let late_press = loss.is_none() && sender == D && tick >= 1;
                if packet.destination == B && (late_plan || late_press) {
                    delayed.push(packet.bytes);
                } else if !(loss.is_none() && sender == A && packet.destination == D && tick > 0) {
                    sessions[packet.destination.0 as usize].receive_datagram(
                        Duration::ZERO,
                        sender,
                        &packet.bytes,
                    );
                }
            }
        }
        if loss.is_none() && tick == 3 {
            release_plans(&mut sessions, &mut delayed);
        }
    }
    for game in &sessions[..2] {
        assert!(game.confirmed_until() >= Tick(4));
    }
    if loss.is_none() {
        delayed_release(sessions);
    } else {
        for game in &mut sessions[..2] {
            for id in [D, H] {
                assert!(
                    matches!(game.pop_event().unwrap(), Some(Event::Disconnected(client)) if client == id)
                );
            }
            assert!(game.pop_event().unwrap().is_none());
        }
    }
    assert_eq!(histories[0][..4], histories[1][..4]);
    histories[0][..4].concat()
}

fn recover_plans(sessions: &mut [Session<Button>; 4], frozen: u32, delayed: &mut Vec<Vec<u8>>) {
    let [a, b, _, _] = sessions;
    assert_eq!(a.confirmed_until().max(b.confirmed_until()), Tick(frozen));
    for id in [D, H] {
        a.connection_lost(id);
        deliver(a, A, b, B);
    }
    freeze(a);
    freeze(b);
    while let Some(bytes) = b.pop_reliable(A) {
        a.receive_reliable(B, &bytes);
    }
    while let Some(bytes) = a.pop_reliable(B) {
        b.receive_reliable(A, &bytes);
    }
    assert!(!a.recovering() && !b.recovering());
    for bytes in delayed.drain(..) {
        b.receive_datagram(Duration::ZERO, A, &bytes);
    }
}

fn release_plans(sessions: &mut [Session<Button>; 4], delayed: &mut Vec<Vec<u8>>) {
    // D does not know H's plan. B is missing D's last press. Even
    // after everyone else votes, neither route can close yet.
    for id in [D, H, B] {
        while let Some(bytes) = sessions[id.0 as usize].pop_reliable(A) {
            sessions[0].receive_reliable(id, &bytes);
        }
    }
    assert!(sessions[0].pop_event().unwrap().is_none());
    assert!(sessions[0].pop_reliable(D).is_none());
    for bytes in delayed.drain(..) {
        sessions[1].receive_datagram(Duration::ZERO, D, &bytes);
    }
    while let Some(bytes) = sessions[1].pop_reliable(A) {
        sessions[0].receive_reliable(B, &bytes);
    }
    for id in [D, H] {
        while let Some(bytes) = sessions[0].pop_reliable(id) {
            sessions[id.0 as usize].receive_reliable(A, &bytes);
        }
    }
    for id in [A, D, H] {
        check_release(&mut sessions[id.0 as usize], id);
    }
}

fn check_release(game: &mut Session<Button>, id: ClientId) {
    assert!(matches!(
        game.pop_event().unwrap(),
        Some(Event::Released {
            client: D,
            reason: ggrsx::Departure::Left
        })
    ));
    if id != D {
        assert!(matches!(
            game.pop_event().unwrap(),
            Some(Event::Released {
                client: H,
                reason: ggrsx::Departure::Kicked
            })
        ));
    }
    assert!(game.pop_event().unwrap().is_none());
}

// Both leavers have shut down. Withhold B's reliable notices for longer
// than a send window. B must not wait forever for ACKs from D or H.
fn delayed_release(mut sessions: [Session<Button>; 4]) {
    for id in [D, H] {
        sessions[0].connection_lost(id);
        let game = &mut sessions[id.0 as usize];
        game.connection_lost(A);
        assert!(
            game.advance_tick(|| panic!("sampled after release"))
                .unwrap()
                .is_none()
        );
    }
    for tick in 5..140 {
        let now = Duration::from_millis(16 * tick);
        for id in [A, B] {
            let index = id.0 as usize;
            sessions[index].handle_timeout(now);
            sessions[index]
                .advance_tick(|| Button(id.0 as u8 + 1))
                .unwrap()
                .unwrap();
            while let Some(packet) = sessions[index].pop_datagram() {
                if matches!(packet.destination, A | B) {
                    sessions[packet.destination.0 as usize].receive_datagram(
                        now,
                        id,
                        &packet.bytes,
                    );
                }
            }
        }
    }
    let [mut a, mut b, _, _] = sessions;
    assert_eq!(a.confirmed_until(), Tick(139));
    assert_eq!(b.confirmed_until(), Tick(140));
    assert!(b.pop_event().unwrap().is_none());
    deliver(&mut a, A, &mut b, B);
    deliver(&mut a, A, &mut b, B);
    check_release(&mut b, B);
}

#[test]
fn authority_ends_play_before_releasing_the_guest() {
    let mut a = Session::<Button>::new(A, A, [B], Options::default()).unwrap();
    let mut b = Session::<Button>::new(B, A, [A], Options::default()).unwrap();
    a.kick(B).unwrap();
    a.advance_tick(|| Button(1)).unwrap();
    b.receive_datagram(Duration::ZERO, A, &a.pop_datagram().unwrap().bytes);
    a.leave();
    deliver(&mut a, A, &mut b, B);
    for game in [&mut a, &mut b] {
        assert!(matches!(
            game.pop_event().unwrap(),
            Some(Event::SessionEnded)
        ));
        assert!(
            game.advance_tick(|| panic!("sampled after end"))
                .unwrap()
                .is_none()
        );
    }
}

fn checksum_backlog() -> String {
    let options = Options {
        checksum_interval: std::num::NonZeroU32::new(1),
        ..Options::default()
    };
    let mut games = [
        Session::new(A, A, [B], options).unwrap(),
        Session::new(B, A, [A], options).unwrap(),
    ];
    for tick in 0..=132 {
        for id in [A, B] {
            if tick == 132 && id == B {
                break;
            }
            let game = &mut games[id.0 as usize];
            let batch = game.advance_tick(|| Button(1)).unwrap().unwrap();
            for step in batch.steps {
                if step.needs_checksum {
                    game.submit_checksum(step.snapshot_tick, id.0 as u128);
                }
            }
            while let Some(packet) = games[id.0 as usize].pop_datagram() {
                games[packet.destination.0 as usize].receive_datagram(
                    Duration::ZERO,
                    id,
                    &packet.bytes,
                );
            }
        }
    }
    let [mut a, mut b] = games;
    assert_eq!(a.confirmed_until(), Tick(132));
    assert_eq!(b.confirmed_until(), Tick(132));
    let mut reports = vec![];
    while let Some(bytes) = b.pop_reliable(A) {
        a.receive_reliable(B, &bytes);
        let Some(Event::Desync {
            tick,
            first: (A, 0),
            second: (B, 1),
        }) = a.pop_event().unwrap()
        else {
            panic!("missing checksum mismatch");
        };
        reports.push(tick.to_string());
    }
    reports.join(",")
}
