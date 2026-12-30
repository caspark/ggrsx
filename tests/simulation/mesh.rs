//! The observer predicts what each client receives from the delivery schedule
//! before it looks at stats, notifications or the rollback inbox.

use super::{
    Coverage, Scenario,
    client::{Expected, Game},
    link::{Control, Message, Packet, Prefix},
    model::{Controls, Reference, Stream, View},
    scenario::{IDS, choice, index},
};
use ggrsx::{Departure, Event, Network, NetworkUpdate, Rollback, Tick};
use std::{collections::VecDeque, time::Duration};

#[derive(Debug, Clone, Copy)]
pub struct Seal {
    pub prefix: u32,
    reason: Departure,
    early: bool,
}

/// One transfer for each (guest, departing source). Count the records taken
/// by the writer separately from those received at the other end of the link.
#[derive(Default)]
struct Transfer {
    stopped: bool,
    upload: u32,
    reported: bool,
    delivered: bool,
    download: u32,
    committed: bool,
}

/// Updates from `Network::drain_updates` still in transit to the game.
/// A later delivery must not replace earlier inputs or stream ends.
struct Delivery {
    due: u64,
    view: View,
    updates: Vec<NetworkUpdate<Controls>>,
}

pub struct Node {
    pub net: Network<Controls>,
    pub game: Game,
    pub active: bool,
    pub incoming: [Prefix; 4],
    pub sealed: [Option<Seal>; 4],
    pub closed: [bool; 4],
    pub assigned: u32,
    pub clock: u32,
    pub produced: View,
    pub published: View,
    in_transit: VecDeque<Delivery>,
    inbox: Vec<NetworkUpdate<Controls>>,
    publications: usize,
    notices: Vec<(usize, Departure)>,
    transfers: [Transfer; 4],
    pub reports: VecDeque<(u32, u128)>,
    pub sent_checksums: Vec<(u32, u128)>,
    pub offset: u64,
}

impl Node {
    pub fn now(&self, time: u64) -> Duration {
        Duration::from_millis(time + self.offset)
    }

    pub fn committed(&self, source: usize) -> bool {
        self.transfers[source].committed
    }

    fn seal(&mut self, source: usize, reason: Departure, declared: Option<u32>) {
        assert!(self.sealed[source].is_none());
        let prefix = self.incoming[source].until;
        let early = declared == Some(prefix);
        self.closed[source] = early;
        self.sealed[source] = Some(Seal {
            prefix,
            reason,
            early,
        });
        self.notices.push((source, reason));
    }

    fn check_updates(&mut self, due: u64, reference: &Reference) {
        let mut updates = Vec::new();
        for update in self.net.drain_updates() {
            assert!(update.activations().next().is_none());
            match update.view() {
                ggrsx::Update::Inputs {
                    client,
                    start,
                    values,
                } => {
                    let i = index(client);
                    let stream = &mut self.produced[i];
                    assert!(!stream.closed && !values.is_empty());
                    assert_eq!(start, Tick(stream.until));
                    let first = stream.until as usize;
                    assert_eq!(
                        values,
                        &reference.scripts[i].inputs[first..first + values.len()]
                    );
                    stream.until += values.len() as u32;
                }
                ggrsx::Update::Left { client, end } => {
                    let i = index(client);
                    assert!(!self.produced[i].closed);
                    assert_eq!(self.produced[i].until, end.0);
                    self.produced[i].closed = true;
                }
                other => panic!("unexpected admission {other:?}"),
            }
            updates.push(update);
        }
        if !updates.is_empty() {
            let due = self.in_transit.back().map_or(due, |d| d.due.max(due));
            self.in_transit.push_back(Delivery {
                due,
                view: self.produced,
                updates,
            });
            self.game.observe_publication(&self.produced, reference);
        }
        for i in 0..4 {
            assert_eq!(
                self.produced[i],
                Stream {
                    until: self.incoming[i].until,
                    closed: self.closed[i]
                },
                "publication of {i}"
            );
        }
    }

    pub fn next_delivery(&self) -> Option<u64> {
        self.in_transit.front().map(|d| d.due)
    }

    pub fn publish(&mut self, now: u64) {
        while self.next_delivery().is_some_and(|due| due <= now) {
            let delivery = self.in_transit.pop_front().unwrap();
            self.published = delivery.view;
            self.inbox.extend(delivery.updates);
            self.publications += 1;
        }
    }
}

pub struct Mesh {
    pub settings: Scenario,
    pub nodes: Vec<Node>,
    pub reference: Reference,
    pub coverage: Coverage,
    pub time: u64,
    originals: Vec<Vec<Vec<u8>>>,
    sent: [[u32; 4]; 4],
    shortcuts: [[bool; 4]; 4],
    // Per directed path, the part of the opening assignment not yet sent.
    opening: [[Option<(u32, u32)>; 4]; 4],
    // Possession reported to Alice, indexed by recipient and original.
    // It never advances Alice's own accepted prefix of that original.
    pub possession: [[u32; 4]; 4],
    sequences: [[u64; 4]; 4],
}

impl Mesh {
    pub fn new(settings: Scenario) -> Self {
        let mut mesh = Self::star(settings);
        for source in 1..mesh.nodes.len() {
            for dest in 1..mesh.nodes.len() {
                if source != dest && mesh.settings.shortcuts[source][dest] {
                    mesh.shortcut(source, dest, true);
                }
            }
        }
        mesh
    }

    pub fn shortcut(&mut self, from: usize, to: usize, enabled: bool) {
        assert!(self.nodes[from].net.set_shortcut(IDS[to], enabled));
        self.shortcuts[from][to] = enabled;
        if !enabled {
            self.opening[from][to] = None;
        }
    }

    pub fn star(settings: Scenario) -> Self {
        let count = settings.players.len();
        let nodes = (0..count)
            .map(|id| {
                let remotes = IDS[..count]
                    .iter()
                    .copied()
                    .filter(|&client| client != IDS[id]);
                let (mut rollback, net) = Rollback::online(
                    IDS[id],
                    IDS[0],
                    remotes,
                    settings.players[id].options(&settings),
                )
                .unwrap();
                rollback
                    .set_target_input_delay(settings.players[id].delay)
                    .unwrap();
                Node {
                    net,
                    game: Game::new(id, rollback, &settings),
                    active: true,
                    incoming: Default::default(),
                    sealed: [None; 4],
                    closed: [false; 4],
                    assigned: 0,
                    clock: 0,
                    produced: View::default(),
                    published: View::default(),
                    in_transit: VecDeque::new(),
                    inbox: Vec::new(),
                    publications: 0,
                    notices: Vec::new(),
                    transfers: Default::default(),
                    reports: VecDeque::new(),
                    sent_checksums: Vec::new(),
                    offset: id as u64 * 611,
                }
            })
            .collect();
        Self {
            nodes,
            reference: Reference::new(&settings),
            settings,
            coverage: Coverage::default(),
            time: 0,
            originals: vec![Vec::new(); count],
            sent: [[0; 4]; 4],
            shortcuts: [[false; 4]; 4],
            opening: [[None; 4]; 4],
            possession: [[0; 4]; 4],
            sequences: [[0; 4]; 4],
        }
    }

    pub fn check(&mut self, id: usize) {
        let node = &mut self.nodes[id];
        assert!(node.active);
        while let Some(event) = node.net.pop_event().unwrap() {
            let Event::Disconnected { client, reason } = event else {
                panic!("unexpected event {event:?}")
            };
            let pos = node
                .notices
                .iter()
                .position(|&pair| pair == (index(client), reason))
                .expect("wrong departure");
            node.notices.remove(pos);
            self.coverage.departures += 1;
        }
        assert!(node.notices.is_empty());
        let latency = choice(self.settings.seed ^ (0x5678 + id as u64), self.time)
            % self.settings.players[id].poll_ms;
        node.check_updates(self.time + latency, &self.reference);
        node.publish(self.time);
        for (i, &peer) in IDS.iter().enumerate() {
            let stats = node.net.network_stats(peer);
            if i == id || i >= self.settings.players.len() || node.sealed[i].is_some() {
                assert!(stats.is_none());
                continue;
            }
            let stats = stats.unwrap();
            assert_eq!(stats.received_until, Tick(node.incoming[i].until));
            if id != 0 && i != 0 {
                // Each tick in this initial roster has exactly one winning path.
                assert_eq!(
                    stats.shortcut_inputs + stats.relayed_inputs,
                    u64::from(node.incoming[i].until)
                );
                continue;
            }
            assert_eq!((stats.shortcut_inputs, stats.relayed_inputs), (0, 0));
            assert_eq!(stats.shortcut_round_trip, None);
            assert_eq!(
                stats.acked_until,
                Tick(node.incoming[i].ack),
                "ack {id} from {i}"
            );
            assert_eq!(stats.acked_until.0 + stats.unacked_inputs, node.assigned);
            assert!(stats.unacked_inputs <= 510);
            self.coverage.backlog = self.coverage.backlog.max(stats.unacked_inputs);
        }
    }

    pub fn issue(&mut self, id: usize) {
        let node = &mut self.nodes[id];
        assert!(node.active);
        self.coverage.stale_attempts += u64::from(node.produced != node.published);
        self.coverage.coalesced += u64::from(node.publications > 1);
        node.publications = 0;
        node.game.issue(
            self.time,
            &mut node.inbox,
            node.published,
            &self.reference,
            &self.settings,
            &mut self.coverage,
        );
    }

    pub fn finish(&mut self, id: usize) {
        self.nodes[id].game.finish(
            self.time,
            &self.reference,
            &self.settings,
            &mut self.coverage,
        );
    }

    pub fn apply(&mut self, id: usize) {
        let node = &mut self.nodes[id];
        let mail = node.game.outbox.pop_front().unwrap();
        node.net.apply(mail.update);
        match mail.expected {
            Expected::Assignment(end) => {
                assert!(end > node.assigned);
                for dest in 1..self.settings.players.len() {
                    if id != 0 && id != dest {
                        if node.assigned == 0 {
                            self.opening[id][dest] = Some((0, end));
                        } else if !self.shortcuts[id][dest] || end > 255 {
                            self.opening[id][dest] = None;
                        }
                    }
                }
                // Compute originals from the script, not
                // from whichever packet or donor happened to arrive first.
                let inputs = &self.reference.scripts[id].inputs;
                for n in node.assigned as usize..end as usize {
                    let mut delta = postcard::to_allocvec(&inputs[n]).unwrap();
                    if n > 0 {
                        let base = postcard::to_allocvec(&inputs[n - 1]).unwrap();
                        for (byte, previous) in delta.iter_mut().zip(base) {
                            *byte ^= previous;
                        }
                    }
                    self.originals[id]
                        .push(postcard::to_allocvec(&bitfield_rle::encode(delta)).unwrap());
                }
                node.assigned = end;
            }
            Expected::Progress { tip, reports } => {
                assert!(tip >= node.clock && tip <= node.game.completed);
                node.clock = tip;
                if id != 0 {
                    node.reports.extend(reports);
                    while node.reports.len() > 128 {
                        node.reports.pop_front();
                    }
                }
            }
        }
        self.check(id);
    }

    pub fn timer(&mut self, id: usize) {
        let node = &mut self.nodes[id];
        self.coverage.busy_timer += u64::from(node.game.work.is_some());
        for (i, prefix) in node.incoming.iter_mut().enumerate() {
            if node.sealed[i].is_none() {
                prefix.resume(&mut 128, if id == 0 { 765 } else { 510 });
            }
        }
        node.net.handle_timeout(node.now(self.time));
        self.check(id);
    }

    pub fn packets(&mut self, id: usize) -> Vec<Packet> {
        let count = self.nodes.len();
        let mut packets = Vec::new();
        let node = &mut self.nodes[id];
        while let Some(packet) = node.net.pop_datagram() {
            assert!(packets.len() < 4096);
            let dest = index(packet.destination);
            assert!(dest != id && node.sealed[dest].is_none());
            assert!(packet.bytes.len() <= self.settings.limit);
            let pair = id == 0 || dest == 0;
            assert!(
                pair || self.shortcuts[id][dest],
                "unexpected guest link {id} -> {dest}"
            );
            let messages = Message::read(&packet.bytes, id, dest, count, &self.originals);
            for &message in &messages {
                match message {
                    Message::Inputs {
                        source,
                        start,
                        end,
                        ack,
                    } if source == id && pair => {
                        assert!(ack <= node.incoming[dest].until);
                        assert!(start <= self.sent[id][dest] && end <= node.assigned);
                        assert!(
                            end <= ack + 255,
                            "assignment without sufficient reverse receipt"
                        );
                        self.coverage.retries += u64::from(start < self.sent[id][dest]);
                        self.coverage.split_packets += u64::from(start > node.incoming[dest].ack);
                        self.sent[id][dest] = self.sent[id][dest].max(end);
                    }
                    Message::Inputs {
                        source,
                        start,
                        end,
                        ack,
                    } => {
                        assert_eq!(ack, 0);
                        if id == 0 {
                            assert_ne!(source, dest);
                            assert!(node.sealed[source].is_none());
                            assert!(end <= node.incoming[source].until, "forward before custody");
                        } else {
                            assert_eq!(source, id);
                            assert!(end <= node.assigned);
                            if let Some((next, limit)) = self.opening[id][dest] {
                                assert_eq!(start, next, "shortcut skipped its initial basis");
                                assert!(end <= limit);
                                self.opening[id][dest] = (end < limit).then_some((end, limit));
                            } else {
                                assert_eq!(end, node.assigned);
                                assert!(end - start <= 2);
                            }
                        }
                    }
                    Message::ShortcutTiming => assert!(!pair),
                    Message::Timing { tip, forwarded } => {
                        if !forwarded {
                            assert_eq!(tip, node.clock);
                        }
                    }
                    Message::Receipt(ack) => assert!(pair && ack <= node.incoming[dest].until),
                    Message::Have { source, until } => {
                        assert_eq!(dest, 0);
                        assert!(source != id && source != 0);
                        assert!(until <= node.incoming[source].until);
                    }
                }
            }
            self.sequences[id][dest] += 1;
            self.coverage.sent += 1;
            packets.push(Packet {
                source: id,
                dest,
                bytes: packet.bytes,
                sequence: self.sequences[id][dest],
                messages,
            });
        }
        packets
    }

    pub fn receive(&mut self, packet: &Packet) {
        self.arrive(packet);
        self.check(packet.dest);
    }

    pub fn arrive(&mut self, packet: &Packet) {
        let source = packet.source;
        let node = &mut self.nodes[packet.dest];
        self.coverage.busy_packet += u64::from(node.game.work.is_some());
        let mut expected_contact = false;
        let mut probe = false;
        if node.sealed[source].is_none() {
            if let Some(ack) = packet.receipt() {
                assert!(ack <= self.sent[packet.dest][source]);
            }
            // All fresh sections reserve their frames before any held
            // successor resumes, even when a later section is a duplicate.
            let mut remaining = 128;
            for message in &packet.messages {
                if let Message::Inputs { start, end, .. } = message {
                    remaining -= end - start;
                }
            }
            for &message in &packet.messages {
                match message {
                    Message::Inputs {
                        source: original,
                        start,
                        ..
                    } => {
                        if node.sealed[original].is_none() {
                            let prefix = &mut node.incoming[original];
                            expected_contact |= start <= prefix.until;
                            prefix.receive(
                                node.assigned,
                                message,
                                if packet.dest == 0 { 765 } else { 510 },
                                &mut remaining,
                            );
                        }
                    }
                    Message::Receipt(_) => {
                        node.incoming[source].receive(node.assigned, message, 510, &mut remaining);
                        expected_contact = true;
                    }
                    Message::Have {
                        source: original,
                        until,
                    } => {
                        if node.sealed[original].is_none() {
                            let seen = &mut self.possession[source][original];
                            *seen = (*seen).max(until);
                            expected_contact = true;
                        }
                    }
                    Message::ShortcutTiming => {}
                    Message::Timing { .. } => probe = true,
                }
            }
        }
        let now = node.now(self.time);
        let before = node
            .net
            .network_stats(IDS[source])
            .and_then(|s| s.last_received);
        let contact = node.net.receive_datagram(now, IDS[source], &packet.bytes);
        if node.sealed[source].is_some() {
            assert!(!contact);
        } else {
            if !probe {
                assert_eq!(
                    contact, expected_contact,
                    "contact for {:?}",
                    packet.messages
                );
            }
            let last = node.net.network_stats(IDS[source]).unwrap().last_received;
            assert_eq!(last, if contact { Some(now) } else { before });
        }
    }

    /// Inline schedule used by the short, hand-directed histories. Take
    /// assignments before execution even if this attempt is going to stall.
    pub fn turn(&mut self, id: usize) -> Vec<Packet> {
        self.issue(id);
        let mut packets = Vec::new();
        while !self.nodes[id].game.outbox.is_empty() {
            self.apply(id);
            packets.extend(self.packets(id));
        }
        if self.nodes[id].game.work.is_some() {
            self.finish(id);
            while !self.nodes[id].game.outbox.is_empty() {
                self.apply(id);
                packets.extend(self.packets(id));
            }
        }
        packets
    }

    pub fn remove(&mut self, source: usize, reason: Departure) {
        assert!(source != 0 && self.nodes[source].active);
        self.coverage.busy_loss |= self.nodes[0].game.work.is_some();
        match reason {
            Departure::Lost => self.nodes[0].net.connection_lost(IDS[source]),
            Departure::Kicked => self.nodes[0].net.kick(IDS[source]).unwrap(),
            Departure::Left => {
                self.nodes[source].net.leave();
                let bytes = self.nodes[source].net.pop_reliable(IDS[0]).unwrap();
                self.receive_leave(source, &bytes);
                return;
            }
        }
        self.nodes[source].active = false;
        self.nodes[0].seal(source, reason, None);
        self.decide();
        self.check(0);
    }

    pub fn receive_leave(&mut self, source: usize, bytes: &[u8]) {
        self.receive_claim(source, bytes, self.nodes[source].assigned);
    }

    pub fn receive_claim(&mut self, source: usize, bytes: &[u8], declared: u32) {
        assert_eq!(
            Control::read(bytes, &self.originals),
            Control::Leave(declared)
        );
        self.nodes[0].net.receive_reliable(IDS[source], bytes);
        self.nodes[source].active = false;
        self.nodes[0].seal(source, Departure::Left, Some(declared));
        if self.nodes[0].closed[source] {
            self.reference.ends[source] = Some(declared);
        }
        self.decide();
        self.check(0);
    }

    fn all_reported(&self, source: usize) -> bool {
        self.nodes[1..]
            .iter()
            .all(|guest| !guest.active || guest.transfers[source].delivered)
    }

    fn decide(&mut self) {
        for source in 1..self.nodes.len() {
            if self.nodes[source].active || self.reference.ends[source].is_some() {
                continue;
            }
            if self.all_reported(source) {
                let end = self.nodes[0].incoming[source].until;
                for guest in &self.nodes[1..] {
                    if guest.active {
                        assert!(guest.sealed[source].unwrap().prefix <= end);
                    }
                }
                self.reference.ends[source] = Some(end);
                self.nodes[0].closed[source] = true;
            }
        }
    }

    /// A pop hands a whole message to a link. A queued report cannot complete
    /// an operation; only delivery can. Every donor starts at the original h.
    pub fn pop(&mut self, from: usize, to: usize) -> Option<Vec<u8>> {
        let bytes = self.nodes[from].net.pop_reliable(IDS[to])?;
        let guest = from.max(to);
        assert_eq!(from.min(to), 0);
        let control = Control::read(&bytes, &self.originals);
        match control {
            Control::Stop(i, h, reason, known) => {
                assert_eq!(from, 0);
                let seal = self.nodes[0].sealed[i].unwrap();
                assert_eq!((h, reason, known), (seal.prefix, seal.reason, seal.early));
                let transfer = &mut self.nodes[guest].transfers[i];
                assert!(!transfer.stopped);
                transfer.stopped = true;
                transfer.upload = h;
            }
            Control::Data(i, tick) => {
                if from == 0 {
                    assert!(self.all_reported(i));
                }
                let r = self.nodes[guest].sealed[i].unwrap().prefix;
                let transfer = &mut self.nodes[guest].transfers[i];
                if from == 0 {
                    assert!(transfer.delivered && !transfer.committed);
                    assert_eq!(tick, transfer.download);
                    assert!(tick < self.reference.ends[i].unwrap());
                    transfer.download += 1;
                } else {
                    assert!(!transfer.reported && tick < r);
                    assert_eq!(tick, transfer.upload);
                    transfer.upload += 1;
                }
            }
            Control::Report(i, r) => {
                assert_eq!(to, 0);
                let h = self.nodes[0].sealed[i].unwrap().prefix;
                assert_eq!(r, self.nodes[guest].sealed[i].unwrap().prefix);
                let transfer = &mut self.nodes[guest].transfers[i];
                assert!(!transfer.reported);
                assert_eq!(transfer.upload, r.max(h));
                transfer.download = r;
                transfer.reported = true;
            }
            Control::Commit(i, end) => {
                assert_eq!(from, 0);
                assert!(self.all_reported(i));
                assert_eq!(self.reference.ends[i], Some(end));
                let transfer = &mut self.nodes[guest].transfers[i];
                assert!(transfer.delivered && !transfer.committed);
                assert_eq!(transfer.download, end);
                transfer.committed = true;
            }
            Control::Checksum(tick, value) => {
                assert_eq!(to, 0);
                let node = &mut self.nodes[guest];
                for (i, seal) in node.sealed.iter().enumerate() {
                    assert!(
                        seal.is_none() || node.transfers[i].reported,
                        "checksum overtook membership"
                    );
                }
                assert_eq!(node.reports.pop_front(), Some((tick, value)));
                node.sent_checksums.push((tick, value));
                self.coverage.checksums += 1;
            }
            other => panic!("unexpected {other:?}"),
        }
        Some(bytes)
    }

    pub fn deliver(&mut self, from: usize, to: usize, bytes: &[u8]) -> Control {
        let control = Control::read(bytes, &self.originals);
        match control {
            Control::Stop(i, h, reason, known) => {
                self.coverage.busy_stop |= self.nodes[to].game.work.is_some();
                if known {
                    assert!(self.nodes[to].incoming[i].until <= h);
                }
                self.nodes[to].seal(i, reason, known.then_some(h));
            }
            Control::Data(i, tick) => {
                self.coverage.transferred += 1;
                let stream = &mut self.nodes[to].incoming[i];
                assert!(tick <= stream.until);
                stream.until = stream.until.max(tick + 1);
            }
            Control::Report(i, _) => {
                self.nodes[from].transfers[i].delivered = true;
                self.decide();
            }
            Control::Commit(i, end) => {
                assert_eq!(self.nodes[to].incoming[i].until, end);
                self.nodes[to].closed[i] = true;
            }
            Control::Checksum(_, _) => (),
            other => panic!("unexpected {other:?}"),
        }
        self.nodes[to].net.receive_reliable(IDS[from], bytes);
        self.check(to);
        control
    }

    pub fn one(&mut self, from: usize, to: usize) -> Control {
        let bytes = self.pop(from, to).expect("missing reliable output");
        self.deliver(from, to, &bytes)
    }

    pub fn flush(&mut self, from: usize, to: usize) {
        for _ in 0..4096 {
            let Some(bytes) = self.pop(from, to) else {
                return;
            };
            self.deliver(from, to, &bytes);
        }
        panic!("unbounded reliable output");
    }
}
