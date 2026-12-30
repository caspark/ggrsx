//! Execute Lean schedules against `Rollback` and `Network`.
//! The interpreter receives only setup and actions. Compare observations
//! after execution, so an expected answer cannot steer a delivery or retry.

use ggrsx::{
    Admission, ClientId, Event, Input, JoinLimits, KickError, LocalUpdate, MembershipChange,
    Network, NetworkUpdate, Options, Rollback, SessionFailure, SyncTest, Tick, Update,
};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, HashSet, VecDeque},
    env,
    fmt::Write,
    fs::File,
    io::{BufRead, BufReader},
    num::{NonZeroU16, NonZeroU32},
    time::Duration,
};

// Distinct nonzero buttons can force two records into separate 64-byte
// packets. This lets the transport drop a prefix without editing a packet.
#[derive(Clone, Default, PartialEq, Serialize, Deserialize)]
struct Button(u8, [u8; 32]);

impl Button {
    fn new(value: u8) -> Self {
        Self(value, [value; 32])
    }

    fn value(&self) -> u8 {
        assert_eq!(self.1, [self.0; 32]);
        self.0
    }
}

impl Input for Button {
    fn predict(&self) -> Self {
        Self::default()
    }

    fn pad(&self) -> Self {
        Self::new(7)
    }

    fn can_skip(&self, _: &Self) -> bool {
        false
    }
}

struct Game {
    rollback: Rollback<Button>,
    inbox: Vec<NetworkUpdate<Button>>,
    outbox: Vec<LocalUpdate>,
    sampled: u32,
    attempt: bool,
    pending: Option<Tick>,
    checksums: Vec<Tick>,
    completed: usize,
    issued: Vec<String>,
    committed: Vec<String>,
}

impl Game {
    fn new(rollback: Rollback<Button>) -> Self {
        let seed = rollback.next_tick().0 as usize;
        Self {
            rollback,
            inbox: vec![],
            outbox: vec![],
            sampled: 0,
            attempt: false,
            pending: None,
            checksums: vec![],
            completed: seed,
            issued: vec![String::new(); seed],
            committed: vec![String::new(); seed],
        }
    }

    fn ask(&mut self, value: u8) -> String {
        assert!(!self.attempt);
        self.attempt = true;
        let previous = self.rollback.confirmed_until();
        let work = self
            .rollback
            .advance_tick(self.inbox.drain(..), || {
                self.sampled += 1;
                Button::new(value)
            })
            .unwrap();
        let assigned = work.assignments.is_some();
        self.outbox.extend(work.assignments);

        if let Some(batch) = work.batch {
            let start = batch.start.0 as usize;
            assert!(!batch.steps.is_empty());
            assert!(batch.start >= previous && start >= self.committed.len());
            assert!(
                start <= self.completed
                    && self.completed - start <= self.rollback.rollback_window()
            );
            self.pending = Some(batch.start);
            self.issued.truncate(start);

            for step in batch.steps {
                let mut frame = String::new();
                for entry in step.inputs.clients {
                    write!(frame, "{}={},", entry.client.0, entry.input.value()).unwrap();
                }
                for change in step.inputs.membership_changes {
                    match change {
                        MembershipChange::Left(id) => write!(frame, "L{},", id.0),
                        MembershipChange::Joined(id) => write!(frame, "J{},", id.0),
                    }
                    .unwrap();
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
        u8::from(assigned).to_string()
    }

    fn finish(&mut self, values: &[u128]) -> String {
        assert!(self.attempt);
        self.attempt = false;
        self.pending = None;

        // A single value applies to every request. Otherwise each executed
        // step with a checksum request must get its own supplied value.
        assert!(!values.is_empty());
        assert!(values.len() == 1 || values.len() == self.checksums.len());
        for (index, tick) in self.checksums.drain(..).enumerate() {
            let checksum = if values.len() == 1 {
                values[0]
            } else {
                values[index]
            };
            assert_eq!(self.rollback.submit_checksum(tick, checksum), None);
        }

        self.completed = self.issued.len();
        let end = self.rollback.confirmed_until().0 as usize;
        self.committed
            .extend_from_slice(&self.issued[self.committed.len()..end]);

        let progress = self.rollback.take_progress().unwrap();
        let sent = progress.is_some();
        self.outbox.extend(progress);
        assert!(self.rollback.take_progress().unwrap().is_none());
        u8::from(sent).to_string()
    }

    fn view(&self, ids: impl Iterator<Item = ClientId>) -> String {
        let mut waiting = String::new();
        for id in ids {
            if self.rollback.waiting_for_input(id) {
                write!(waiting, "{},", id.0).unwrap();
            }
        }
        format!(
            "{}:{}:{}:{}:{}:{}:{}:{}",
            self.sampled,
            self.rollback.inputs_known_until(),
            self.rollback.confirmed_until(),
            self.pending.map_or_else(|| "-".into(), |t| t.to_string()),
            self.completed,
            waiting,
            self.issued.concat(),
            self.committed.concat()
        )
    }
}

fn events(network: &mut Network<Button>, authority: ClientId) -> String {
    let mut result = String::from("events:");
    loop {
        match network.pop_event() {
            Ok(None) => return result,
            Ok(Some(Event::Disconnected { client, reason })) => {
                write!(result, "{reason:?}{},", client.0).unwrap()
            }
            Ok(Some(Event::Desync(d))) => {
                let mut pair = [d.first, d.second];
                pair.sort_by_key(|p| p.0);
                let [(a, x), (b, y)] = pair;
                write!(result, "{}:{}={x}:{}={y},", d.tick, a.0, b.0).unwrap();
            }
            Ok(Some(Event::SessionEnded)) => result.push_str("end,"),
            Ok(Some(Event::Kicked)) => result.push_str("kicked,"),
            Ok(Some(Event::Cancelled)) => result.push_str("cancelled,"),
            Err(error) => {
                assert_eq!(network.pop_event().unwrap_err(), error);
                assert!(network.pop_datagram().is_none());
                assert!(network.pop_reliable(authority).is_none());
                assert!(network.next_timeout().is_none());
                match error {
                    SessionFailure::AuthorityLost => result.push_str("failed,"),
                    SessionFailure::ReplayMismatch(t) => write!(result, "mismatch{t},").unwrap(),
                    SessionFailure::InconsistentRecovery => result.push_str("inconsistent,"),
                    SessionFailure::InvalidControl(id) => {
                        write!(result, "invalid{},", id.0).unwrap()
                    }
                    _ => panic!("unexpected failure: {error:?}"),
                }
                return result;
            }
        }
    }
}

fn drain(network: &mut Network<Button>, inbox: &mut Vec<NetworkUpdate<Button>>) -> String {
    let mut facts = String::from("facts:");
    for update in network.drain_updates() {
        match update.view() {
            Update::Inputs {
                client,
                start,
                values,
            } => {
                assert!(!values.is_empty());
                for (offset, value) in values.iter().enumerate() {
                    let tick = start.0.checked_add(u32::try_from(offset).unwrap()).unwrap();
                    write!(facts, "{}/{tick}={},", client.0, value.value()).unwrap();
                }
            }
            Update::Left { client, end } => write!(facts, "L{}/{end},", client.0).unwrap(),
            Update::Through(tick) => write!(facts, "T{tick},").unwrap(),
            Update::Live => facts.push_str("live,"),
            Update::Admitted { client, latest } => {
                write!(facts, "A{}/{latest},", client.0).unwrap()
            }
        }
        for (client, t, j, f) in update.activations() {
            write!(facts, "M{}/{t}/{j}/{f},", client.0).unwrap();
        }
        inbox.push(update);
    }
    facts
}

fn exact<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> T {
    let (value, tail) = postcard::take_from_bytes(bytes).unwrap();
    assert!(tail.is_empty());
    value
}

fn optional(t: Option<u32>) -> String {
    t.map_or_else(|| "-".into(), |i| i.to_string())
}

type Key = (u64, u64);
type Period = (Key, Option<u32>, u32, u32);

fn period(((id, serial), announcement, j, f): Period) -> String {
    format!("{id}.{serial}:{}:{j}:{f}", optional(announcement))
}

// The observer parses frame boundaries, not the compressed payload. The
// receiving Network and the game expose the decoded values independently.
fn frames(mut rest: &[u8]) -> String {
    let mut result = String::new();
    assert!(!rest.is_empty());
    while !rest.is_empty() {
        if rest[0] == 0 {
            let ((_, id, serial, g, p), tail) =
                postcard::take_from_bytes::<(u8, u64, u64, u8, u8)>(rest).unwrap();
            write!(result, "M{id}.{serial}/{g}/{p}").unwrap();
            rest = tail;
        }
        let (n, tail) = postcard::take_from_bytes::<u32>(rest).unwrap();
        assert!(n > 0);
        rest = &tail[n as usize..];
        result.push('.');
    }
    result
}

fn admission_control(kind: u32, body: &[u8]) -> String {
    match kind {
        8 => {
            let ((id, serial), seed, g, p, lag) = exact::<(Key, u32, u8, u8, u32)>(body);
            format!("begin:{id}.{serial}:{seed}:{g}:{p}:{lag}")
        }
        9 => {
            let ((p, last), raw) = postcard::take_from_bytes::<(Period, bool)>(body).unwrap();
            assert!(last);
            let base = (!raw.is_empty()).then(|| u32::from(exact::<Button>(raw).value()));
            format!("basis:{}:{last}:{}", period(p), optional(base))
        }
        10 if body.is_empty() => "seeded".into(),
        11 | 18 => {
            let (((id, serial), tick), raw) =
                postcard::take_from_bytes::<(Key, u32)>(body).unwrap();
            let name = if kind == 11 { "past" } else { "tail" };
            format!("{name}:{id}.{serial}:{tick}:{}", frames(raw))
        }
        12 => {
            let ((id, serial), end) = exact::<(Key, u32)>(body);
            format!("gone:{id}.{serial}:{end}")
        }
        13 => {
            let (tick, sum) = exact::<(u32, Option<u128>)>(body);
            format!(
                "through:{tick}:{}",
                sum.map_or_else(|| "-".into(), |s| s.to_string())
            )
        }
        14 => format!("replayed:{}", exact::<u32>(body)),
        15 => {
            let ((id, serial), round, cut, first, future) =
                exact::<(Key, u64, u32, u32, bool)>(body);
            format!("arm:{id}.{serial}:{round}:{cut}:{first}:{future}")
        }
        16 => {
            let (p, round, cut) = exact::<(Period, u64, u32)>(body);
            format!("source:{}:{round}:{cut}", period(p))
        }
        17 => {
            let (p, end) = exact::<(Period, u32)>(body);
            format!("closed:{}:{end}", period(p))
        }
        19 | 21 => {
            let (round, tick) = exact::<(u64, u32)>(body);
            let name = if kind == 19 { "armed" } else { "vote" };
            format!("{name}:{round}:{tick}")
        }
        20 | 22 | 23 => {
            let name = match kind {
                20 => "ready",
                22 => "reset",
                _ => "released",
            };
            format!("{name}:{}", exact::<u64>(body))
        }
        24 => {
            let ((id, serial), round) = exact::<(Key, u64)>(body);
            format!("won:{id}.{serial}:{round}")
        }
        25 => {
            let (id, serial) = exact::<Key>(body);
            format!("absent:{id}.{serial}")
        }
        26 if body.is_empty() => "cancel".into(),
        _ => panic!("bad admission control {kind}"),
    }
}

fn datagram(to: ClientId, bytes: &[u8]) -> String {
    let ((generation, kind), body) = postcard::take_from_bytes::<(u64, u32)>(bytes).unwrap();
    let mut text = format!("{}:{generation}:", to.0);
    let (kind, body) = if kind == 4 {
        let ((round, inner), tail) = postcard::take_from_bytes::<(u64, u32)>(body).unwrap();
        write!(text, "r{round}:").unwrap();
        (inner, tail)
    } else {
        (kind, body)
    };
    match kind {
        0 => {
            let ((start, ack), records) = postcard::take_from_bytes::<(u32, u32)>(body).unwrap();
            write!(text, "i{start}/{ack}/{}", frames(records)).unwrap();
        }
        1 => write!(text, "a{}", exact::<u32>(body)).unwrap(),
        2 => {
            let (sent, tick) = exact::<(Duration, u32)>(body);
            write!(text, "ping{}/{tick}", sent.as_millis()).unwrap();
        }
        5 if body.is_empty() => text.push_str("probe"),
        6 if body.is_empty() => text.push_str("echo"),
        _ => panic!("unexpected packet {kind}"),
    }
    text
}

// Inspect actual bytes before passing them, unchanged, to the other endpoint.
fn describe(bytes: &[u8], roster: Option<&BTreeMap<ClientId, u64>>) -> String {
    let key = |(id, serial): (u64, u64)| {
        if let Some(initial) = roster {
            assert_eq!(initial[&ClientId(id)], serial);
            id.to_string()
        } else {
            format!("{id}.{serial}")
        }
    };
    assert!(bytes.len() <= 65_535);
    let (kind, body) = postcard::take_from_bytes::<u32>(bytes).unwrap();
    match kind {
        0 => {
            let (source, count, reason, is_final, first) =
                exact::<((u64, u64), u32, u32, bool, Option<u32>)>(body);
            let id = key(source);
            let mut result = format!("stop:{id}:{count}:{reason}:{is_final}");
            if roster.is_some() {
                assert_eq!(first, Some(0));
            } else {
                write!(result, ":{}", optional(first)).unwrap();
            }
            result
        }
        1 => {
            let ((source, tick), record) =
                postcard::take_from_bytes::<((u64, u64), u32)>(body).unwrap();
            let id = key(source);
            assert!(!exact::<Vec<u8>>(record).is_empty());
            format!("data:{id}:{tick}")
        }
        2 | 3 => {
            let (source, count) = exact::<((u64, u64), u32)>(body);
            let id = key(source);
            let tag = if kind == 2 { "report" } else { "commit" };
            format!("{tag}:{id}:{count}")
        }
        4 => {
            let (tick, value) = exact::<(u32, u128)>(body);
            format!("checksum:{tick}:{value}")
        }
        5 => format!("leave:{}", exact::<u32>(body)),
        6 if body.is_empty() => "kicked".into(),
        7 if body.is_empty() => "end".into(),
        8..=26 if roster.is_none() => admission_control(kind, body),
        _ => panic!("unexpected control kind {kind}"),
    }
}

type Links<T> = BTreeMap<(ClientId, ClientId), VecDeque<T>>;

struct Harness {
    authority: ClientId,
    options: Options,
    initial: BTreeMap<ClientId, u64>,
    // Saved transport bytes deliberately survive route replacement.
    mail: Links<Vec<u8>>,
    saved: BTreeMap<(ClientId, ClientId, u32), Vec<u8>>,
    games: BTreeMap<ClientId, Game>,
    networks: BTreeMap<ClientId, Network<Button>>,
    now: Duration,
    datagrams: Links<Vec<Vec<u8>>>,
    reliable: Links<Vec<u8>>,
}

impl Harness {
    fn new(setup: &str) -> Self {
        let (setup, joining) = setup
            .split_once('!')
            .map_or((setup, None), |(setup, ticks)| {
                (
                    setup,
                    Some(JoinLimits {
                        clients: 8,
                        ticks: ticks.parse().unwrap(),
                        bytes: 8 * 1024 * 1024,
                    }),
                )
            });
        let mut fields = setup.split(':');
        let authority = client(fields.next().unwrap());
        let options = Options {
            joining,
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
        let mut networks = BTreeMap::new();
        for &(id, max_prediction, replay) in &roster {
            let peers = roster
                .iter()
                .map(|&(peer, _, _)| peer)
                .filter(|&peer| peer != id);
            let sync_test = replay.map_or(SyncTest::Disabled, |distance| SyncTest::Replay {
                distance,
                verify: false,
            });
            let (rollback, network) = Rollback::online(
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
            let distance = replay.map_or(0, |n| usize::from(n.get()));
            assert_eq!(
                rollback.required_snapshot_count(),
                1 + distance.max(max_prediction as usize)
            );
            assert!(games.insert(id, Game::new(rollback)).is_none());
            networks.insert(id, network);
        }
        assert!(games.contains_key(&authority));
        Self {
            authority,
            options,
            initial: games
                .keys()
                .enumerate()
                .map(|(i, &id)| (id, i as u64 + 1))
                .collect(),
            mail: Links::new(),
            saved: BTreeMap::new(),
            games,
            networks,
            now: Duration::ZERO,
            datagrams: Links::new(),
            reliable: Links::new(),
        }
    }

    // Each held burst is one transport action regardless of packet splitting.
    // Ordinary bursts can carry receipts. Hold only input packets, and make
    // an out-of-order action prove that it really left a hole.
    fn send<'a>(&mut self, from: ClientId, routes: impl Iterator<Item = &'a str>) {
        let mut bursts = BTreeMap::<_, Vec<_>>::new();
        while let Some(packet) = self.networks.get_mut(&from).unwrap().pop_datagram() {
            let ((generation, kind), _) =
                postcard::take_from_bytes::<(u64, u32)>(&packet.bytes).unwrap();
            if self.options.joining.is_none() {
                assert_eq!(
                    generation,
                    self.initial[&from].max(self.initial[&packet.destination])
                );
            }
            assert!(kind <= 3);
            bursts
                .entry(packet.destination)
                .or_default()
                .push((kind, packet.bytes));
        }
        for route in routes {
            let (mode, id) = route.split_at(1);
            let to = client(id);
            assert!(to != from && self.games.contains_key(&to));
            let packets = bursts.remove(&to).unwrap_or_default();
            let inputs = packets.iter().filter(|(kind, _)| *kind == 0).count();
            match mode {
                "?" => assert_eq!(inputs, 0, "unexpected input on flush"),
                "~" => assert!(inputs > 1, "missing out-of-order suffix"),
                "+" | "=" | ">" => assert!(inputs > 0, "missing input burst {from:?} to {to:?}"),
                _ => panic!("unknown route {route}"),
            }
            if matches!(mode, "+" | "=") {
                let held = self.datagrams.entry((from, to)).or_default();
                if mode == "=" {
                    held.clear();
                }
                held.push_back(
                    packets
                        .into_iter()
                        .filter(|p| p.0 == 0)
                        .map(|p| p.1)
                        .collect(),
                );
                continue;
            }
            let mut skip_first = mode == "~";
            for (kind, bytes) in packets {
                if mode == "~" && kind != 0 {
                    continue;
                }
                if skip_first {
                    skip_first = false;
                    continue;
                }
                self.networks
                    .get_mut(&to)
                    .unwrap()
                    .receive_datagram(self.now, from, &bytes);
            }
        }
    }

    // Some(None) consumes a command without an observation. None passes
    // through to the shared worker, timer and control operations below.
    fn admission(
        &mut self,
        op: &str,
        id: ClientId,
        args: &mut std::str::Split<'_, char>,
    ) -> Option<Option<String>> {
        let mut arg = || args.next().expect("missing argument");
        let result = match op {
            "join" => {
                let options = Options {
                    max_prediction: arg().parse().unwrap(),
                    ..self.options
                };
                let network = Network::join(id, self.authority, options).unwrap();
                assert!(self.networks.insert(id, network).is_none());
                None
            }
            "retire" => {
                assert_ne!(id, self.authority);
                assert!(self.networks.remove(&id).is_some());
                self.games.remove(&id);
                // Control queues belong to the old authenticated connection.
                // Datagrams retain the original sender and bytes across reuse.
                self.reliable.retain(|&(a, b), _| a != id && b != id);
                None
            }
            "time" => {
                let now = Duration::from_millis(arg().parse().unwrap());
                assert!(now >= self.now);
                self.now = now;
                None
            }
            "prepare" => {
                let to = client(arg());
                let policy = Admission {
                    lead: arg().parse().unwrap(),
                    prefix: arg().parse().unwrap(),
                    max_lag: arg().parse().unwrap(),
                };
                Some(
                    self.networks
                        .get_mut(&id)
                        .unwrap()
                        .prepare(to, policy)
                        .map_or_else(|e| format!("{e:?}"), |tick| format!("seed:{tick}")),
                )
            }
            "cancel" => Some(
                self.networks
                    .get_mut(&id)
                    .unwrap()
                    .cancel(client(arg()))
                    .to_string(),
            ),
            "replayed" => Some(optional(
                self.networks[&id]
                    .replayed_until(client(arg()))
                    .map(|t| t.0),
            )),
            "snapshot" => Some(optional(self.networks[&id].snapshot_tick().map(|t| t.0))),
            "restore" => {
                let game = self
                    .networks
                    .get_mut(&id)
                    .unwrap()
                    .start_replay(Tick(arg().parse().unwrap()));
                let restored = game.is_some();
                if let Some(game) = game {
                    assert!(self.games.insert(id, Game::new(game)).is_none());
                }
                Some(restored.to_string())
            }
            "status" => {
                let rb = &self.games[&id].rollback;
                Some(format!(
                    "{}:{}:{}:{}",
                    rb.next_tick(),
                    optional(rb.local_start().map(|t| t.0)),
                    rb.catching_up(),
                    rb.effective_input_delay()
                ))
            }
            "route" => {
                let to = client(arg());
                let network = &self.networks[&id];
                let route = network.route(to);
                assert_eq!(
                    route,
                    network
                        .routes()
                        .find(|(peer, _)| *peer == to)
                        .map(|(_, r)| r)
                );
                Some(route.map_or_else(|| "closed".into(), |r| format!("{r:?}")))
            }
            "link" => Some(self.networks[&id].network_stats(client(arg())).map_or_else(
                || "none".into(),
                |s| {
                    let last = s
                        .last_received
                        .map_or_else(|| "-".into(), |t| t.as_millis().to_string());
                    format!(
                        "{}:{}:{}:{}:{}:{last}",
                        s.send_from,
                        s.sent_until,
                        s.acked_until,
                        s.received_until,
                        s.unacked_inputs
                    )
                },
            )),
            "udp" => {
                let packet = self
                    .networks
                    .get_mut(&id)
                    .unwrap()
                    .pop_datagram()
                    .expect("missing datagram");
                let description = datagram(packet.destination, &packet.bytes);
                self.mail
                    .entry((id, packet.destination))
                    .or_default()
                    .push_back(packet.bytes);
                Some(description)
            }
            "save" => {
                let to = client(arg());
                let slot = arg().parse().unwrap();
                let bytes = self.mail[&(id, to)].front().unwrap().clone();
                assert!(self.saved.insert((id, to, slot), bytes).is_none());
                None
            }
            "deliver" | "duplicate" | "drop" => {
                let to = client(arg());
                let bytes = if op == "duplicate" {
                    self.saved[&(id, to, arg().parse().unwrap())].clone()
                } else {
                    self.mail
                        .get_mut(&(id, to))
                        .unwrap()
                        .pop_front()
                        .expect("empty datagram link")
                };
                if op == "drop" {
                    None
                } else {
                    Some(
                        self.networks
                            .get_mut(&to)
                            .unwrap()
                            .receive_datagram(self.now, id, &bytes)
                            .to_string(),
                    )
                }
            }
            _ => return None,
        };
        Some(result)
    }

    fn apply(&mut self, action: &str) -> Option<String> {
        let mut args = action.split(':');
        let op = args.next().unwrap();
        let id = client(args.next().unwrap());
        if self.options.joining.is_some()
            && let Some(result) = self.admission(op, id, &mut args)
        {
            assert!(args.next().is_none(), "extra argument in {action}");
            return result;
        }
        let game = self.games.get_mut(&id);
        let network = self.networks.get_mut(&id).unwrap();
        let mut observation = None;
        match op {
            "ask" => observation = Some(game.unwrap().ask(args.next().unwrap().parse().unwrap())),
            "finish" => {
                let values: Vec<_> = args.by_ref().map(|value| value.parse().unwrap()).collect();
                observation = Some(game.unwrap().finish(&values));
            }
            "apply" => {
                for update in game.unwrap().outbox.drain(..) {
                    network.apply(update);
                }
            }
            "drain" => {
                if let Some(game) = game {
                    observation = Some(drain(network, &mut game.inbox));
                } else {
                    assert!(network.drain_updates().next().is_none());
                    observation = Some("facts:".into());
                }
            }
            "delay" => game
                .unwrap()
                .rollback
                .set_target_input_delay(args.next().unwrap().parse().unwrap())
                .unwrap(),
            "kick" => network.kick(client(args.next().unwrap())).unwrap(),
            "repeat-kick" => {
                let to = client(args.next().unwrap());
                assert_eq!(network.kick(to), Err(KickError::NotActiveGuest(to)));
            }
            "leave" => network.leave(),
            "lost" => network.connection_lost(client(args.next().unwrap())),
            "timer" => {
                let now = Duration::from_millis(args.next().unwrap().parse().unwrap());
                assert!(now >= self.now);
                self.now = now;
                network.handle_timeout(now);
            }
            "send" => self.send(id, args.by_ref()),
            "probe" => {
                let to = client(args.next().unwrap());
                let mut probes = String::new();
                while let Some(packet) = network.pop_datagram() {
                    let ((generation, kind), body) =
                        postcard::take_from_bytes::<(u64, u32)>(&packet.bytes).unwrap();
                    assert_eq!(
                        generation,
                        self.initial[&id].max(self.initial[&packet.destination])
                    );
                    if packet.destination == to && kind == 2 {
                        let (_, tick) = exact::<(Duration, u32)>(body);
                        write!(probes, "{tick},").unwrap();
                    }
                }
                observation = Some(probes);
            }
            "malformed" => {
                let to = client(args.next().unwrap());
                let mut bytes = self.datagrams[&(id, to)].front().unwrap()[0].clone();
                bytes.push(0x80);
                let receiver = self.networks.get_mut(&to).unwrap();
                let contact = receiver.network_stats(id).unwrap().last_received;
                assert!(!receiver.receive_datagram(self.now, id, &bytes));
                assert_eq!(receiver.network_stats(id).unwrap().last_received, contact);
            }
            "packet" | "late" => {
                let to = client(args.next().unwrap());
                let packets = self
                    .datagrams
                    .get_mut(&(id, to))
                    .unwrap()
                    .pop_front()
                    .expect("missing burst");
                assert!(!packets.is_empty());
                for bytes in packets {
                    let contact = self
                        .networks
                        .get_mut(&to)
                        .unwrap()
                        .receive_datagram(self.now, id, &bytes);
                    if op == "late" {
                        assert!(!contact);
                    }
                }
            }
            "take" => {
                let to = client(args.next().unwrap());
                let bytes = network.pop_reliable(to).expect("missing reliable message");
                observation = Some(describe(
                    &bytes,
                    self.options.joining.is_none().then_some(&self.initial),
                ));
                self.reliable.entry((id, to)).or_default().push_back(bytes);
            }
            "inject" => {
                let to = client(args.next().unwrap());
                let bytes: Vec<u8> = args.by_ref().map(|byte| byte.parse().unwrap()).collect();
                self.networks
                    .get_mut(&to)
                    .unwrap()
                    .receive_reliable(id, &bytes);
            }
            "receive" => {
                let to = client(args.next().unwrap());
                let bytes = self
                    .reliable
                    .get_mut(&(id, to))
                    .unwrap()
                    .pop_front()
                    .expect("empty reliable link");
                self.networks
                    .get_mut(&to)
                    .unwrap()
                    .receive_reliable(id, &bytes);
            }
            "empty" => assert!(
                network.pop_reliable(client(args.next().unwrap())).is_none(),
                "unexpected reliable message"
            ),
            "quiet" => assert!(network.pop_datagram().is_none(), "unexpected datagram"),
            "stats" => {
                observation = Some(
                    network
                        .network_stats(client(args.next().unwrap()))
                        .map_or_else(
                            || "closed".to_owned(),
                            |s| {
                                format!(
                                    "{}:{}:{}",
                                    s.received_until, s.acked_until, s.unacked_inputs
                                )
                            },
                        ),
                );
            }
            "view" => observation = Some(game.unwrap().view(self.networks.keys().copied())),
            "events" => observation = Some(events(network, self.authority)),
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
    let mut harness = Harness::new(commands.next().unwrap());
    let mut observations = vec![];
    for (i, command) in commands.enumerate() {
        let result =
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| harness.apply(command)))
                .unwrap_or_else(|_| panic!("action {} ({command}) failed on path {path}", i + 1));
        for game in harness.games.values() {
            assert_eq!(game.rollback.next_tick().0 as usize, game.issued.len());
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
fn compare_histories() {
    let Some(path) = env::var_os("GGRSX_TRACES") else {
        replay(
            "first prediction",
            "0:1200:0:0/1/0:1/1/0 ask:0:1 apply:0 view:0 finish:0:0 apply:0 view:0",
            "1 1:0:0:0:0:1,:0=1,1=0,;: 1 1:0:0:-:1:1,:0=1,1=0,;:",
        );
        replay(
            "press arrives after loss",
            "0:1200:0:0/1/0:1/1/0:2/8/0 ask:2:1 apply:2 finish:2:0 apply:2 send:2:+1
             lost:0:2 events:0 packet:2:1 drain:1 take:0:1 receive:0:1 events:1
             take:1:0 receive:1:0 drain:0 take:1:0 receive:1:0 drain:0
             take:0:1 receive:0:1 drain:1 ask:0:1 apply:0 view:0",
            "1 1 events:Lost2, facts:2/0=1, stop:2:0:2:false events:Lost2, data:2:0 facts:2/0=1,
             report:2:1 facts:L2/1, commit:2:1 facts:L2/1, 1 1:0:0:0:0:1,:0=1,1=0,2=1,;:",
        );
        return;
    };
    let expected = match env::var("GGRSX_DEPTH").unwrap().as_str() {
        "1" => (15_018, 15_018, 0x11c49952c9781346a978668fa2209a65_u128),
        "2" => (573_749, 573_749, 0x21e6091fefea9aee40ea7a36fa7859ef_u128),
        _ => panic!("unknown campaign"),
    };
    compare(File::open(path).unwrap(), expected);
}

#[test]
fn compare_admissions() {
    let Some(path) = env::var_os("GGRSX_ADMISSIONS") else {
        replay(
            "refused timing",
            "0:1200:0:0/0/0!64 prepare:0:7:200:60:20 route:0:7 events:0",
            "InvalidTiming closed events:",
        );
        return;
    };
    let expected = match env::var("GGRSX_DEPTH").unwrap().as_str() {
        "1" => (254, 254, 0xf760b06e27afb8b4b0555137b890a36c_u128),
        "2" => (532, 532, 0x8782e95bd6d3eea6f099ceb3e130c018_u128),
        _ => panic!("unknown campaign"),
    };
    compare(File::open(path).unwrap(), expected);
}

fn compare(file: File, expected: (usize, usize, u128)) {
    let mut paths = HashSet::new();
    let mut scripts = HashSet::new();
    let mut obligations = Vec::new();
    for line in BufReader::new(file).lines() {
        let line = line.unwrap();
        let (path, trace) = line.trim().split_once(char::is_whitespace).unwrap();
        assert!(paths.insert(path.to_owned()), "duplicate path {path}");
        let (script, expected) = trace.split_once('|').unwrap();
        replay(path, script, expected);
        obligations.push(obligation(script, expected));
        scripts.insert(obligation(script, ""));
    }
    obligations.sort_unstable();
    let manifest = fingerprint(obligations.into_iter().flat_map(u128::to_le_bytes));
    assert!(!paths.is_empty());
    assert_eq!(
        (paths.len(), scripts.len(), manifest),
        expected,
        "review changed trace obligations: {manifest:032x}"
    );
    println!(
        "Compared {} distinct paths ({} distinct scripts)",
        paths.len(),
        scripts.len()
    );
}

#[test]
fn authority_shutdown() {
    replay(
        "authority shutdown",
        "0:1200:0:0/8/0:1/8/0 leave:0 events:0 take:0:1 receive:0:1 events:1 lost:1:0 events:1",
        "events:end, end events:end, events:",
    );
}
