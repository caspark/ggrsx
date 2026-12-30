//! Real sessions with independently scheduled application snapshots, control
//! links, mesh packets and game workers. Index connections by creation order;
//! indices never go on the wire or into the simulated game.

mod cases;
mod game;
mod schedules;
mod traffic;

use super::model::Controls;
use super::scenario::{IDS, Scenario, index};
use game::{Game, Handoff, History, Player};
use ggrsx::*;
use std::{
    collections::{BTreeMap, BTreeSet},
    time::Duration,
};
use traffic::{Incoming, Key, Packet, Period, Recovery, Round, frame, read};

const POLICY: Admission = Admission {
    lead: 8,
    prefix: 2,
    max_lag: 48,
};
const LIMITS: JoinLimits = JoinLimits {
    clients: 8,
    ticks: 1024,
    bytes: 4 * 1024 * 1024,
};

struct Node {
    net: Network<Controls>,
    game: Option<Game>,
    pin: (u32, u128),
    connected: bool,
    // Authority quorum membership can precede both local proof and play.
    committed: bool,
    // Completed host and learner tips when the authority awards the slot.
    commitment: Option<(u32, u32)>,
    inbox: Vec<NetworkUpdate<Controls>>,
    // A replacement offer changes only the host's destination. Another
    // worker may still be sending to the old player until Stop or Reset.
    endpoints: BTreeMap<ClientId, usize>,
    incoming: BTreeMap<usize, Incoming>,
    // Authoritative history and repairs arrive independently of direct data.
    reliable_inputs: BTreeSet<(usize, u32)>,
    // A guest must receive the end on its own FIFO, even after another
    // survivor has learned the authority's final decision.
    end_receipts: BTreeSet<usize>,
    // The learner may now hand direct inputs to the game.
    live: bool,
    round: Option<u64>,
    through: u32,
    replayed: Option<u32>,
    notices: BTreeSet<usize>,
    checksums: Vec<u32>,
}

impl Node {
    fn new(net: Network<Controls>, game: Option<Game>, pin: (u32, u128)) -> Self {
        Self {
            net,
            committed: game.is_some(),
            commitment: None,
            live: game.is_some(),
            game,
            pin,
            connected: true,
            inbox: vec![],
            endpoints: BTreeMap::new(),
            incoming: BTreeMap::new(),
            reliable_inputs: BTreeSet::new(),
            end_receipts: BTreeSet::new(),
            round: None,
            through: pin.0,
            replayed: None,
            notices: BTreeSet::new(),
            checksums: vec![],
        }
    }

    fn game(&self) -> &Game {
        self.game.as_ref().unwrap()
    }
}

#[derive(Default, Debug)]
struct Evidence {
    admissions: Vec<usize>,
    resets: u32,
    future_votes: u32,
    repairs: Vec<(usize, usize, usize, u32)>,
    direct_before_source: u32,
    history_before_restore: u32,
    concurrent_replay: bool,
    won: BTreeSet<(usize, usize)>,
    cancellations: u32,
    zero_stops: u32,
    marker_before_won: u32,
}

struct Lab {
    settings: Scenario,
    limits: JoinLimits,
    h: History,
    nodes: Vec<Node>,
    rounds: BTreeMap<u64, Round>,
    recovery: BTreeMap<usize, Recovery>,
    evidence: Evidence,
    now: u64,
}

impl Lab {
    fn new(count: usize, settings: Scenario, limits: JoinLimits) -> Self {
        let mut lab = Self {
            settings,
            limits,
            h: History::default(),
            nodes: vec![],
            rounds: BTreeMap::new(),
            recovery: BTreeMap::new(),
            evidence: Evidence::default(),
            now: 0,
        };
        for (i, &id) in IDS[..count].iter().enumerate() {
            let serial = IDS[..count].iter().filter(|&&x| x <= id).count() as u64;
            lab.h.players.push(Player::new(
                &lab.settings,
                i,
                serial,
                Admission {
                    prefix: 0,
                    ..POLICY
                },
                true,
            ));
        }
        for (i, &id) in IDS[..count].iter().enumerate() {
            let remotes = IDS[..count].iter().copied().filter(|&x| x != id);
            let (rollback, net) = Rollback::online(id, IDS[0], remotes, lab.options(i)).unwrap();
            let game = Game::new(rollback, (0, 0), &lab.h, false, lab.options(i));
            let mut node = Node::new(net, Some(game), (0, 0));
            for (j, &remote) in IDS[..count].iter().enumerate() {
                if j != i {
                    node.endpoints.insert(remote, j);
                }
            }
            lab.nodes.push(node);
        }
        lab
    }

    fn options(&self, seat: usize) -> Options {
        Options {
            joining: Some(self.limits),
            ..self.settings.players[seat].options(&self.settings)
        }
    }

    fn offer(&mut self, seat: usize, policy: Admission) -> usize {
        let id = IDS[seat];
        let pin = self.nodes[0].game().pin();
        let tick = self.nodes[0].net.prepare(id, policy).unwrap();
        assert_eq!(tick, Tick(pin.0));
        assert_eq!(
            self.nodes[0].net.prepare(id, policy),
            Err(PrepareError::InUse)
        );
        let i = self.nodes.len();
        self.h.players.push(Player::new(
            &self.settings,
            seat,
            i as u64 + 1,
            policy,
            false,
        ));
        self.nodes.push(Node::new(
            Network::join(id, IDS[0], self.options(seat)).unwrap(),
            None,
            pin,
        ));
        self.nodes[0].endpoints.insert(id, i);
        self.nodes[i].endpoints.insert(IDS[0], 0);
        assert_eq!(self.nodes[0].net.route(id), Some(Route::Preparing));
        assert!(self.nodes[0].net.network_stats(id).is_none());
        i
    }

    fn restore(&mut self, i: usize) {
        let requested = self.options(index(self.h.players[i].id));
        let node = &mut self.nodes[i];
        if node.game.is_some() {
            return;
        }
        let Some(s) = node.net.snapshot_tick() else {
            return;
        };
        assert_eq!(s, Tick(node.pin.0));
        assert!(node.net.start_replay(Tick(s.0 + 1)).is_none());
        let rollback = node.net.start_replay(s).unwrap();
        assert!(node.net.start_replay(s).is_none());
        node.game = Some(Game::new(rollback, node.pin, &self.h, true, requested));
        self.check(i);
    }

    fn check(&mut self, i: usize) {
        let node = &mut self.nodes[i];
        if let Some(event) = node.net.pop_event().unwrap() {
            panic!("unexpected event at {i}: {event:?}");
        }
        let mut advantage: Option<f64> = None;
        for (id, route) in node.net.routes() {
            assert_eq!(node.net.route(id), Some(route));
            let remote = node.endpoints[&id];
            let stats = node.net.network_stats(id);
            if route == Route::Preparing {
                assert!(stats.is_none());
                continue;
            }
            let stats = stats.unwrap();
            if let Some(rx) = node.incoming.get_mut(&remote) {
                rx.observe(stats.received_until.0);
            }
            if route == Route::Playing {
                assert!(
                    !node.game().rollback.catching_up(),
                    "pre-entry peer used for pacing"
                );
            }
            assert!(stats.send_from <= stats.acked_until && stats.acked_until <= stats.sent_until);
            assert!(stats.unacked_inputs <= 510);
            if route == Route::Playing && stats.round_trip.is_some() {
                advantage =
                    Some(advantage.map_or(stats.tick_advantage, |v| v.max(stats.tick_advantage)));
            }
        }
        assert_eq!(node.net.tick_advantage(), advantage.unwrap_or_default());

        for fact in node.net.drain_updates() {
            if let Update::Admitted { client, latest } = fact.view() {
                assert_eq!(i, 0);
                // Only the authority sees every registration immediately.
                let j = self.h.latest(client);
                assert!(self.h.pending.replace((j, latest.0)).is_none());
                self.evidence.admissions.push(j);
            }
            match fact.view() {
                Update::Live => {
                    assert!(node.committed && !node.live);
                    node.live = true;
                }
                Update::Inputs {
                    client,
                    start,
                    values,
                } => {
                    for n in start.0..start.0 + values.len() as u32 {
                        let source = self
                            .h
                            .players
                            .iter()
                            .rposition(|p| p.id == client && p.start.is_some_and(|s| s <= n))
                            .unwrap();
                        let reliable = node.reliable_inputs.remove(&(source, n));
                        let direct = node.incoming.get(&source).is_some_and(|r| n < r.accepted);
                        assert!(
                            reliable || (node.live && direct),
                            "unreceived {source}:{n} on {i}"
                        );
                    }
                    for (id, t, _, first) in fact.activations() {
                        let source = self.h.marker(t.0).unwrap();
                        assert_eq!(self.h.players[source].id, id);
                        node.incoming
                            .entry(source)
                            .or_insert_with(|| Incoming::at(first.0));
                    }
                }
                Update::Left { client, end } => {
                    let source = self
                        .h
                        .players
                        .iter()
                        .position(|p| p.id == client && p.end == Some(end.0))
                        .expect("unknown end");
                    assert!(
                        i == 0 || node.end_receipts.remove(&source),
                        "end before commitment on {i}"
                    );
                }
                _ => (),
            }
            node.inbox.push(fact);
        }
        if node.game.is_none() {
            assert!(node.inbox.is_empty());
        }

        // One irrevocable obligation. Every current voter, including future
        // sources, must belong to this same successful round.
        if i == 0
            && let Some((j, latest)) = self.h.pending
            && !self.nodes[j].committed
        {
            assert!(self.recovery.values().all(|r| r.waiting.is_empty()));
            let r = &self.rounds[&self.nodes[j].round.unwrap()];
            assert_eq!(r.candidate, Some(j));
            assert!(r.ready);
            assert_eq!(self.nodes[j].replayed, Some(r.cut));
            let policy = self.h.players[j].policy;
            assert!(self.nodes[0].game().tip() <= r.cut + policy.max_lag);
            assert!(self.nodes[j].game().tip() >= r.cut);
            let sources = self.members();
            assert_eq!(r.sources, sources);
            let mut floor = r.floor(&self.h, 0);
            for source in sources.into_iter().filter(|&x| x != 0) {
                floor = floor.min(r.votes[&source]);
            }
            assert_eq!(
                latest,
                floor + 255 - u32::from(policy.lead) - u32::from(policy.prefix)
            );
            self.nodes[j].commitment =
                Some((self.nodes[0].game().tip(), self.nodes[j].game().tip()));
            self.nodes[j].committed = true;
            assert_eq!(
                self.nodes[0].net.route(self.h.players[j].id),
                Some(Route::Committed)
            );
        }
    }

    fn members(&self) -> BTreeSet<usize> {
        self.nodes
            .iter()
            .enumerate()
            .filter_map(|(i, n)| (n.connected && n.committed).then_some(i))
            .collect()
    }

    fn attempt(&mut self, i: usize, deferred: Option<&mut Vec<Handoff>>) -> bool {
        self.check(i);
        let n = &mut self.nodes[i];
        assert!(n.connected);
        let game = n.game.as_mut().unwrap();
        let moves = game.attempt(
            i,
            &mut self.h,
            std::mem::take(&mut n.inbox),
            &mut n.net,
            deferred,
        );
        self.decide();
        self.check(i);
        moves
    }

    fn apply(&mut self, handoff: Handoff) {
        handoff.apply(&mut self.h, &mut self.nodes[0].net);
        self.decide();
    }

    fn work(&mut self, i: usize, speed: usize) {
        self.restore(i);
        let Some(game) = &self.nodes[i].game else {
            return;
        };
        let budget = if game.rollback.catching_up() {
            speed
        } else {
            1
        };
        for _ in 0..budget {
            if !self.attempt(i, None) || !self.nodes[i].game().rollback.catching_up() {
                break;
            }
        }
        self.evidence.concurrent_replay |= self
            .nodes
            .iter()
            .filter(|n| {
                n.connected
                    && n.game
                        .as_ref()
                        .is_some_and(|g| g.rollback.catching_up() && g.tip() > n.pin.0)
            })
            .count()
            >= 2;
    }

    fn packets(&mut self, i: usize) -> Vec<Packet> {
        let mut packets = vec![];
        while let Some(d) = self.nodes[i].net.pop_datagram() {
            assert!(d.bytes.len() <= self.settings.limit && packets.len() < 4096);
            let j = self.nodes[i].endpoints[&d.destination];
            packets.push(Packet::inspect(&self.h, i, j, d.bytes));
        }
        packets
    }

    fn deliver(&mut self, p: &Packet) -> bool {
        let (i, j) = (p.from, p.to);
        let sender = self.h.players[i].id;
        let contact =
            self.nodes[j]
                .net
                .receive_datagram(Duration::from_millis(self.now), sender, &p.bytes);
        let current = self.nodes[j].endpoints.get(&sender) == Some(&i);
        assert!(!contact || current);
        if let Some(number) = p.round {
            let r = self.rounds.entry(number).or_default();
            if p.tag == 0 && !r.sources.contains(&i) {
                self.evidence.direct_before_source += 1;
            }
            if contact {
                match p.tag {
                    1 => {
                        assert!(p.ack <= r.delivered[&j], "receipt past a direct gap");
                        r.receipts
                            .entry(j)
                            .and_modify(|v| *v = (*v).max(p.ack))
                            .or_insert(p.ack);
                    }
                    6 => {
                        r.echoes.insert(j);
                    }
                    _ => (),
                }
            }
        }

        if p.tag == 0 {
            let node = &mut self.nodes[j];
            // Trial packets can be held until the missing predecessor or
            // decoder basis arrives. Their immediate contact result is false.
            let known =
                self.h.players[i].marker.is_none() || j == 0 || node.incoming.contains_key(&i);
            let grounded = current
                && match p.round {
                    Some(round) => {
                        node.round == Some(round) && self.rounds[&round].sources.contains(&i)
                    }
                    None => known && node.net.route(sender).is_some(),
                };
            if grounded {
                let incoming = node
                    .incoming
                    .entry(i)
                    .or_insert_with(|| Incoming::at(self.h.players[i].first()));
                incoming.offer(p);
                if let Some(round) = p.round {
                    self.rounds
                        .get_mut(&round)
                        .unwrap()
                        .delivered
                        .insert(i, incoming.offered);
                }
            } else {
                assert!(!contact);
            }
        }
        self.check(j);
        contact
    }

    fn pop(&mut self, i: usize, j: usize) -> Option<Vec<u8>> {
        let bytes = self.nodes[i].net.pop_reliable(self.h.players[j].id);
        self.check(i);
        let bytes = bytes?;
        assert!(bytes.len() <= 65535);
        if bytes[0] == 4 {
            let pair = read::<(u32, u128)>(&bytes[1..]);
            assert_eq!(
                self.nodes[i].game.as_mut().unwrap().reports.pop_front(),
                Some(pair)
            );
            self.nodes[i].checksums.push(pair.0);
        }
        Some(bytes)
    }

    // Observe on delivery, not on writer acceptance. Control discriminants
    // are Postcard enum indices. Recovery uses zero counts until a marker
    // establishes the first absolute tick; the game never sees those counts.
    fn control(&mut self, i: usize, j: usize, bytes: &[u8]) {
        let data = &bytes[1..];
        self.nodes[j]
            .net
            .receive_reliable(self.h.players[i].id, bytes);
        match bytes[0] {
            0 => {
                let ((id, serial), initial, reason, early, first) =
                    read::<(Key, u32, u32, bool, Option<u32>)>(data);
                let source = self.h.key(id, serial);
                let recovery = &self.recovery[&source];
                assert_eq!(
                    (initial, reason, early, first),
                    (recovery.initial, 2, false, recovery.first)
                );
                self.evidence.zero_stops += u32::from(first.is_none());
                let node = &mut self.nodes[j];
                assert_eq!(node.endpoints.remove(&id), Some(source));
                let incoming = node.incoming.entry(source).or_default();
                let prefix = recovery.first.map_or(0, |f| f.max(incoming.accepted));
                assert!(incoming.sealed.replace(prefix).is_none());
                assert!(node.notices.insert(source));
                assert!(
                    matches!(node.net.pop_event().unwrap(),Some(Event::Disconnected{client,reason:Departure::Lost}) if client==id)
                );
            }
            1 | 11 | 18 => {
                let (((id, serial), tick), record) =
                    postcard::take_from_bytes::<(Key, u32)>(data).unwrap();
                let source = self.h.key(id, serial);
                assert!(frame(&self.h, source, tick, record).is_empty());
                self.nodes[j].reliable_inputs.insert((source, tick));
                if bytes[0] == 1 {
                    self.evidence.repairs.push((i, j, source, tick));
                    if j == 0 {
                        let r = self.recovery.get_mut(&source).unwrap();
                        assert!(r.waiting.contains(&i) && tick <= r.received);
                        r.received = r.received.max(tick + 1);
                    }
                }
            }
            2 | 3 => {
                let ((id, serial), end) = read::<(Key, u32)>(data);
                let source = self.h.key(id, serial);
                let r = self.recovery.get_mut(&source).unwrap();
                if bytes[0] == 2 {
                    assert!(r.waiting.remove(&i));
                    assert_eq!(Some(end), self.nodes[i].incoming[&source].sealed);
                    assert!(end <= r.received);
                    self.decide();
                } else {
                    assert!(r.waiting.is_empty());
                    assert_eq!(end, r.received);
                    assert!(self.nodes[j].end_receipts.insert(source));
                }
            }
            4 => (),
            tag => self.admission_control(i, j, tag, data),
        }
        self.check(j);
    }

    fn admission_control(&mut self, i: usize, j: usize, tag: u8, data: &[u8]) {
        match tag {
            8 => {
                let ((id, serial), s, policy) = read::<(Key, u32, Admission)>(data);
                assert_eq!(self.h.key(id, serial), j);
                assert_eq!(s, self.nodes[j].pin.0);
                let expect = self.h.players[j].policy;
                assert_eq!(
                    (policy.lead, policy.prefix, policy.max_lag),
                    (expect.lead, expect.prefix, expect.max_lag)
                );
            }
            9 => {
                let ((((id, serial), marker, start, first), last), base) =
                    postcard::take_from_bytes::<(Period, bool)>(data).unwrap();
                let p = &self.h.players[self.h.key(id, serial)];
                assert_eq!((marker, Some(start), first), (p.marker, p.start, p.first()));
                let s = self.nodes[j].pin.0;
                assert!(last);
                if s > first {
                    assert_eq!(base, postcard::to_allocvec(p.input(s - 1)).unwrap());
                } else {
                    assert!(base.is_empty());
                }
            }
            10 | 23 | 25 => (),
            12 => {
                let ((id, serial), end) = read::<(Key, u32)>(data);
                let source = self.h.key(id, serial);
                assert_eq!(self.h.players[source].end, Some(end));
                assert!(self.nodes[j].end_receipts.insert(source));
            }
            13 => {
                let (through, sum) = read::<(u32, Option<u128>)>(data);
                let expected = (self.settings.interval != 0
                    && through.is_multiple_of(self.settings.interval))
                .then(|| self.nodes[0].game().actual[through as usize]);
                assert_eq!(sum, expected);
                assert!(through <= self.nodes[0].game().confirmed);
                let n = &mut self.nodes[j];
                assert_eq!(through, n.through + 1);
                assert!(through <= n.replayed.unwrap_or(n.pin.0) + 128);
                n.through = through;
                self.evidence.history_before_restore += u32::from(n.game.is_none());
            }
            14 => {
                let tip = read::<u32>(data);
                assert!(tip <= self.nodes[i].game().tip());
                self.nodes[i].replayed = Some(tip);
                if !self.nodes[i].committed
                    && self.nodes[0].net.route(self.h.players[i].id).is_some()
                {
                    assert_eq!(
                        self.nodes[0].net.replayed_until(self.h.players[i].id),
                        Some(Tick(tip))
                    );
                }
            }
            15 => {
                let ((id, serial), number, cut, first, future) =
                    read::<(Key, u64, u32, u32, bool)>(data);
                let candidate = self.h.key(id, serial);
                assert!(self.nodes[j].endpoints.insert(id, candidate).is_none());
                let source = &self.h.players[j];
                assert_eq!(first, source.first());
                assert_eq!(future, source.marker.is_some() && first >= cut);
                let r = self.rounds.entry(number).or_default();
                r.identify(candidate, cut);
            }
            16 => {
                let (((id, serial), marker, start, first), number, cut) =
                    read::<(Period, u64, u32)>(data);
                let source = self.h.key(id, serial);
                let p = &self.h.players[source];
                assert_eq!((marker, Some(start), first), (p.marker, p.start, p.first()));
                let r = self.rounds.entry(number).or_default();
                r.identify(j, cut);
                assert!(r.sources.insert(source));

                // The authority link already exists for snapshot transfer.
                assert_eq!(
                    self.nodes[j].endpoints.insert(id, source),
                    (source == 0).then_some(0)
                );
                self.nodes[j].round = Some(number);
                self.nodes[j]
                    .incoming
                    .insert(source, Incoming::at(cut.max(first)));
            }
            17 => {
                let (((id, serial), marker, start, first), end) = read::<(Period, u32)>(data);
                let source = self.h.key(id, serial);
                let p = &self.h.players[source];
                assert_eq!(
                    (marker, Some(start), first, Some(end)),
                    (p.marker, p.start, p.first(), p.end)
                );
                assert!(self.nodes[j].end_receipts.insert(source));
            }
            19 => {
                let (number, cut) = read::<(u64, u32)>(data);
                assert_eq!(self.nodes[j].round, Some(number));
                assert_eq!(self.nodes[j].through, cut);
            }
            20 => {
                let number = read::<u64>(data);
                let r = self.rounds.get_mut(&number).unwrap();
                assert_eq!(self.nodes[i].replayed, Some(r.cut));
                r.ready = true;
            }
            21 => {
                let (number, vote) = read::<(u64, u32)>(data);
                let r = self.rounds.get_mut(&number).unwrap();
                assert!(vote <= r.floor(&self.h, i));
                if self.h.players[i].first() >= r.cut && r.echoes.contains(&i) {
                    self.evidence.future_votes += 1;
                }
                r.votes.insert(i, vote);
            }
            22 => {
                let number = read::<u64>(data);
                let candidate = self.rounds[&number].candidate.unwrap();
                let node = &mut self.nodes[j];
                if j == candidate {
                    assert_eq!(node.round.take(), Some(number));
                    node.endpoints.retain(|_, source| *source == 0);
                    node.incoming.clear();
                    node.end_receipts.clear();
                } else {
                    let id = self.h.players[candidate].id;
                    assert_eq!(node.endpoints.remove(&id), Some(candidate));
                }
                self.evidence.resets += 1;
            }
            24 => {
                let ((id, serial), number) = read::<(Key, u64)>(data);
                let winner = self.h.key(id, serial);
                assert_eq!(self.nodes[winner].round, Some(number));
                assert!(self.evidence.won.insert((j, winner)));
                if self.nodes[j].game().rollback.local_start().is_some() && j == winner {
                    self.evidence.marker_before_won += 1;
                }
            }
            26 => {
                assert!(!self.nodes[j].committed);
                assert!(matches!(
                    self.nodes[j].net.pop_event().unwrap(),
                    Some(Event::Cancelled)
                ));
                self.nodes[j].connected = false;
                self.evidence.cancellations += 1;
            }
            tag => panic!("unexpected control {tag}"),
        }
    }

    fn decide(&mut self) {
        for (&i, r) in &self.recovery {
            let p = &mut self.h.players[i];
            if r.waiting.is_empty() && p.applied {
                let end = r.first.map_or_else(|| p.first(), |_| r.received);
                if let Some(old) = p.end.replace(end) {
                    assert_eq!(end, old);
                }
            }
        }
    }

    fn lose(&mut self, i: usize) {
        let id = self.h.players[i].id;
        assert!(i != 0 && self.nodes[i].connected);
        self.nodes[i].connected = false;
        assert_eq!(self.nodes[0].endpoints.remove(&id), Some(i));
        self.nodes[0].net.connection_lost(id);
        self.nodes[i].net.connection_lost(IDS[0]);
        assert_eq!(
            self.nodes[i].net.pop_event().unwrap_err(),
            SessionFailure::AuthorityLost
        );
        assert!(self.nodes[i].net.drain_updates().next().is_none());
        assert!(self.nodes[i].net.pop_reliable(IDS[0]).is_none());
        assert!(self.nodes[i].net.pop_datagram().is_none());

        if self.nodes[i].committed {
            let first = self.h.players[i].applied.then(|| self.h.players[i].first());
            let initial = first.map_or(0, |f| {
                f.max(self.nodes[0].incoming.entry(i).or_default().accepted)
            });
            self.nodes[0].incoming.entry(i).or_default().sealed = Some(initial);
            for r in self.recovery.values_mut() {
                r.waiting.remove(&i);
            }
            let mut waiting = self.members();
            waiting.remove(&0);
            self.recovery.insert(
                i,
                Recovery {
                    first,
                    initial,
                    received: initial,
                    waiting,
                },
            );
            assert!(
                matches!(self.nodes[0].net.pop_event().unwrap(),Some(Event::Disconnected{client,reason:Departure::Lost}) if client==id)
            );
            self.decide();
        }
        self.check(0);
    }

    // Directed cases can advance workers and individual links separately.
    fn fixed(count: usize, prediction: u32) -> Self {
        let mut settings = Scenario::fixed(4, prediction);
        settings.interval = 3;
        Self::new(count, settings, LIMITS)
    }

    fn flush(&mut self, i: usize, j: usize) {
        for _ in 0..4096 {
            let Some(bytes) = self.pop(i, j) else { return };
            self.control(i, j, &bytes);
        }
        panic!("unbounded control");
    }

    fn drain(&mut self) {
        assert!(self.pump(None).is_none());
    }

    fn pump(&mut self, pause: Option<usize>) -> Option<Vec<u8>> {
        for _ in 0..1024 {
            let mut changed = false;
            for i in 0..self.nodes.len() {
                if !self.nodes[i].connected {
                    continue;
                }
                if i > 0 {
                    for (from, to) in [(0, i), (i, 0)] {
                        if let Some(bytes) = self.pop(from, to) {
                            if pause == Some(to) && bytes[0] == 24 {
                                return Some(bytes);
                            }
                            self.control(from, to, &bytes);
                            changed = true;
                        }
                    }
                }
                for p in self.packets(i) {
                    if self.nodes[p.to].connected {
                        self.deliver(&p);
                    }
                    changed = true;
                }
            }
            if !changed {
                return None;
            }
        }
        panic!("nonquiescent mesh");
    }

    fn before_notice(&mut self, c: usize) -> Vec<u8> {
        for _ in 0..20 {
            for i in 0..self.nodes.len() {
                self.work(i, 6);
            }
            if let Some(won) = self.pump(Some(c)) {
                assert!(self.nodes[c].committed);
                assert_eq!(self.h.players[c].marker, None);
                assert!(self.nodes[c].game().rollback.catching_up());
                return won;
            }
        }
        panic!("no notice");
    }

    fn turns(&mut self, count: usize) {
        for _ in 0..count {
            self.now += 17;
            for i in 0..self.nodes.len() {
                if self.nodes[i].connected {
                    self.nodes[i]
                        .net
                        .handle_timeout(Duration::from_millis(self.now));
                    self.work(i, 6);
                }
            }
            self.drain();
        }
    }

    fn await_commit(&mut self, i: usize) {
        for _ in 0..80 {
            self.turns(1);
            if self.nodes[i].committed {
                assert_eq!(self.h.players[i].marker, None);
                return;
            }
        }
        panic!("candidate {i} never committed");
    }

    fn recover(&mut self) {
        let goal = self
            .nodes
            .iter()
            .filter_map(|n| n.game.as_ref().map(Game::tip))
            .max()
            .unwrap()
            + 96;
        for _ in 0..512 {
            self.turns(1);
            if self
                .nodes
                .iter()
                .all(|n| !n.connected || n.game().confirmed >= goal)
            {
                self.verify(goal);
                return;
            }
        }
        panic!("failed to confirm through {goal}");
    }

    fn verify(&self, goal: u32) {
        for (i, n) in self.nodes.iter().enumerate().filter(|(_, n)| n.connected) {
            let g = n.game();
            assert!(g.confirmed >= goal && g.sampled > 0 && n.committed);
            g.verify_effects(&self.h, i);
            assert_eq!(
                g.actual[..=(goal - n.pin.0) as usize],
                self.nodes[0].game().actual[n.pin.0 as usize..=goal as usize]
            );
            if i != 0 && self.settings.interval != 0 {
                assert!(
                    n.checksums
                        .last()
                        .is_some_and(|&tick| tick + self.settings.interval > goal)
                );
            }
            for j in self.members() {
                if i == j {
                    continue;
                }
                let stats = n.net.network_stats(self.h.players[j].id).unwrap();
                assert!(stats.acked_until.0 >= goal && stats.received_until.0 >= goal);
            }
        }
    }
}
