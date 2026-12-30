//! Guests upload to the authority, which forwards accepted inputs to other
//! guests and learners. Even when a direct copy arrives first, the recipient
//! sends its receipt to the authority. Only the authority path retries.

use super::*;
use serde::{Deserialize, Serialize};
use std::ops::Range;

/// Zero distinguishes these packets from the nonzero generation of probes.
/// A run header is followed by a one-byte count and that many original frames.
/// Keep the worst-case reservation in `wire::Record::new` in step with this.
#[derive(Clone, Copy, Serialize, Deserialize)]
enum Section {
    Primary(u64, Tick, Tick), // original serial, start, causal reverse receipt
    Copy(u64, Tick),          // forward or shortcut
    Trial(u64, u64, Tick),    // round, original serial, start; no upload yet
    Have(u64, Tick),          // original serial, consecutive possession
    TrialHave(u64, u64, Tick),
}

impl Section {
    fn bytes(self, scratch: &mut [u8; 32]) -> &[u8] {
        postcard::to_slice(&self, scratch).expect("three integers and a one-byte tag fit")
    }
}

struct Packet {
    bytes: Vec<u8>,
    budget: wire::Budget,
    sections: u32,
    target: usize,
    max: usize,
}

impl Packet {
    fn new(generation: u64, options: Options) -> Self {
        Self {
            bytes: postcard::to_allocvec(&(0u8, generation)).unwrap(),
            budget: wire::Budget::default(),
            sections: 0,
            target: options.target_bytes,
            max: options.max_bytes,
        }
    }

    fn receipt(&mut self, section: Section) -> bool {
        let mut buf = [0; 32];
        let header = section.bytes(&mut buf);
        if self.sections == wire::PACKET_RECORDS || self.bytes.len() + header.len() > self.target {
            return false;
        }
        self.bytes.extend_from_slice(header);
        self.sections += 1;
        true
    }

    /// Nothing is split inside a frame. Only a single record, with no
    /// competing receipt or other run, may exceed the target.
    fn run<'a>(
        &mut self,
        section: Section,
        range: Range<Tick>,
        mut frame: impl FnMut(Tick) -> Option<(&'a [u8], usize)>,
    ) -> Result<Tick, SessionFailure> {
        let mut next = range.start;
        if self.sections == wire::PACKET_RECORDS {
            return Ok(next);
        }
        let mut buf = [0; 32];
        let header = section.bytes(&mut buf);
        let count = self.bytes.len() + header.len();
        for tick in range.start.ticks_until(range.end) {
            let (bytes, expanded) = frame(tick).ok_or(SessionFailure::HistoryUnavailable(tick))?;
            let size = if tick == range.start {
                count + 1
            } else {
                self.bytes.len()
            } + bytes.len();
            if self.sections == 0 && size > self.max {
                return Err(SessionFailure::InputTooLarge);
            }
            if (self.sections != 0 && size > self.target) || !self.budget.reserve(1, expanded) {
                break;
            }
            if tick == range.start {
                self.bytes.extend_from_slice(header);
                self.bytes.push(0);
                self.sections += 1;
            }
            self.bytes[count] += 1;
            self.bytes.extend_from_slice(bytes);
            next = tick.window_end(1);
        }
        Ok(next)
    }
}

#[derive(Clone, Copy, Default)]
struct Turn {
    last_source: Option<ClientId>,
    last_receipt: Option<ClientId>,
    receipts_first: bool,
    direct: Option<(u64, Tick)>,
}

#[derive(Clone, Copy)]
struct Receipt {
    serial: u64,
    round: Option<u64>,
    until: Tick,
}

#[derive(Default)]
pub(super) struct Distribution {
    last_destination: Option<ClientId>,
    turns: BTreeMap<ClientId, Turn>,
    receipts: BTreeMap<ClientId, Receipt>,
}

// Never restart an unfinished pass when more assignments or retries arrive.
// The next pass gets a new endpoint, even under continuous production.
fn due(
    sending: &mut Option<Range<Tick>>,
    pending: &mut bool,
    start: Tick,
    head: Tick,
) -> Option<Range<Tick>> {
    if sending.as_ref().is_some_and(|range| range.end <= start) {
        *sending = None;
    }
    if sending.is_none() && std::mem::take(pending) && start < head {
        *sending = Some(start..head);
    }
    let range = sending.as_mut()?;
    range.start = range.start.max(start);
    Some(range.clone())
}

fn rotate(ids: &mut [ClientId], last: Option<ClientId>) {
    if let Some(last) = last {
        let offset = ids.partition_point(|&id| id <= last);
        ids.rotate_left(offset);
    }
}

pub(super) fn receipt<I: Input>(network: &mut Network<I>, source: ClientId) {
    let Some(peer) = network.peers.get(&source) else {
        return;
    };
    // A relay or timer can release an earlier held shortcut. Preserve
    // any queued host-only receipt, but never qualify the trial with
    // this mixed prefix. After promotion ordinary feedback resumes.
    if network.learner.is_some() && peer.trial.as_ref().is_some_and(|t| t.mixed) {
        return;
    }
    let round = if network.local != network.authority
        && (network.learner.is_some() || network.period.is_none())
    {
        peer.trial
            .as_ref()
            .or_else(|| network.peers.get(&network.authority)?.trial.as_ref())
            .map(|trial| trial.round)
    } else {
        None
    };
    // No packet queue: retain one cumulative fact per installed stream.
    // A reset can replace a decoder without changing the original serial.
    network
        .distribution
        .receipts
        .retain(|id, _| network.peers.contains_key(id));
    network.distribution.receipts.insert(
        source,
        Receipt {
            serial: peer.serial,
            round,
            until: peer.rx.until,
        },
    );
}

pub(super) fn pop_distribution<I: Input>(network: &mut Network<I>) -> Option<Datagram> {
    let host = network.local == network.authority;
    network
        .distribution
        .turns
        .retain(|id, _| network.peers.contains_key(id));
    // Empty polls are common. Do not allocate a packet or clone each
    // destination's source list just to discover that nothing changed.
    let mut destinations: Vec<_> = network
        .peers
        .iter()
        .filter_map(|(&id, peer)| {
            let ready = if host || id == network.authority {
                owes_receipt(network, id)
                    || (network.period.is_some()
                        && (peer.pending_send
                            || peer.sending.is_some()
                            || peer
                                .forward
                                .values()
                                .any(|lane| lane.pending_send || lane.sending.is_some())))
            } else {
                peer.shortcut
                    && peer.committed
                    && network.period.is_some()
                    && network.distribution.turns.get(&id).and_then(|t| t.direct)
                        != Some((peer.serial, network.output.until))
            };
            ready.then_some(id)
        })
        .collect();
    rotate(&mut destinations, network.distribution.last_destination);
    if !host {
        // The required upload never waits for an optional copy.
        if let Some(i) = destinations.iter().position(|&id| id == network.authority) {
            destinations[..=i].rotate_right(1);
        }
    }
    for destination in destinations {
        let mut turn = network
            .distribution
            .turns
            .get(&destination)
            .copied()
            .unwrap_or_default();
        let result = if host || destination == network.authority {
            required_packet(network, destination, &mut turn)
        } else {
            Ok(shortcut_packet(network, destination, &mut turn))
        };
        network.distribution.turns.insert(destination, turn);
        match result {
            Ok(Some(bytes)) => {
                network.distribution.last_destination = Some(destination);
                return Some(Datagram { destination, bytes });
            }
            Ok(None) => (),
            Err(error) => {
                network.events.fail(error);
                return None;
            }
        }
    }
    None
}

fn owes_receipt<I: Input>(network: &Network<I>, destination: ClientId) -> bool {
    if destination == network.authority {
        !network.distribution.receipts.is_empty()
    } else {
        network.distribution.receipts.contains_key(&destination)
    }
}

fn required_packet<I: Input>(
    network: &mut Network<I>,
    destination: ClientId,
    turn: &mut Turn,
) -> Result<Option<Vec<u8>>, SessionFailure> {
    let peer = &network.peers[&destination];
    let mut packet = Packet::new(network.key.serial.max(peer.serial), network.options);
    // Large single frames can leave no room even for a receipt. Alternate
    // first claim when both classes are ready so neither can starve.
    if turn.receipts_first {
        write_receipts(network, destination, turn, &mut packet);
    }
    if network.period.is_some() && network.learner.is_none() {
        write_runs(network, destination, turn, &mut packet)?;
    }
    if !turn.receipts_first {
        write_receipts(network, destination, turn, &mut packet);
    }
    if packet.sections == 0 {
        return Ok(None);
    }
    turn.receipts_first = !turn.receipts_first && owes_receipt(network, destination);
    Ok(Some(packet.bytes))
}

fn write_receipts<I: Input>(
    network: &mut Network<I>,
    destination: ClientId,
    turn: &mut Turn,
    packet: &mut Packet,
) {
    let mut sources: Vec<_> = network
        .distribution
        .receipts
        .keys()
        .copied()
        .filter(|&s| destination == network.authority || destination == s)
        .collect();
    rotate(&mut sources, turn.last_receipt);
    for source in sources {
        let receipt = network.distribution.receipts[&source];
        let valid = network.peers.get(&source).is_some_and(|p| {
            p.serial == receipt.serial
                && receipt.until <= p.rx.until
                && match receipt.round {
                    Some(round) => p
                        .trial
                        .as_ref()
                        .or_else(|| network.peers.get(&network.authority)?.trial.as_ref())
                        .is_some_and(|t| t.round == round),
                    None => network.learner.is_none() && network.period.is_some(),
                }
        });
        if valid {
            let section = match receipt.round {
                Some(round) => Section::TrialHave(round, receipt.serial, receipt.until),
                None => Section::Have(receipt.serial, receipt.until),
            };
            if !packet.receipt(section) {
                break;
            }
            turn.last_receipt = Some(source);
        }
        network.distribution.receipts.remove(&source);
    }
}

fn write_runs<I: Input>(
    network: &mut Network<I>,
    destination: ClientId,
    turn: &mut Turn,
    packet: &mut Packet,
) -> Result<(), SessionFailure> {
    let peer = &network.peers[&destination];
    let round = if peer.binding() {
        None
    } else if network.local == network.authority {
        let Some(trial) = &peer.trial else {
            return Ok(());
        };
        Some(trial.round)
    } else {
        return Ok(());
    };
    let mut sources: Vec<_> = peer.forward.keys().copied().collect();
    let index = sources.partition_point(|&id| id < network.local);
    sources.insert(index, network.local);
    rotate(&mut sources, turn.last_source);
    for source in sources {
        let before = packet.sections;
        let complete = if source == network.local {
            write_primary(network, destination, round, packet)?
        } else {
            write_forward(network, destination, source, round, packet)?
        };
        if packet.sections != before {
            turn.last_source = Some(source);
        }
        if !complete {
            break;
        }
    }
    Ok(())
}

fn write_primary<I: Input>(
    network: &mut Network<I>,
    destination: ClientId,
    round: Option<u64>,
    packet: &mut Packet,
) -> Result<bool, SessionFailure> {
    let peer = network.peers.get_mut(&destination).unwrap();
    let Some(range) = due(
        &mut peer.sending,
        &mut peer.pending_send,
        peer.acked,
        network.output.until,
    ) else {
        return Ok(true);
    };
    if !peer.committed && !network.output.records.contains_key(&range.start) {
        // The host's offer manager owns cancellation/reset on lost coverage.
        peer.sending = None;
        return Ok(true);
    }

    // The recipient may learn its first input tick from this very packet.
    // Until we receive a record, do not acknowledge the implicit defaults.
    let ack = if peer.period.is_some_and(|p| p.first == peer.rx.until) {
        Tick::ZERO
    } else {
        peer.rx.until
    };
    let section = match round {
        Some(round) => Section::Trial(round, network.key.serial, range.start),
        None => Section::Primary(network.key.serial, range.start, ack),
    };
    let next = packet.run(section, range.clone(), |tick| {
        let record = network.output.records.get(&tick)?;
        Some((&record.bytes, record.decoded_len))
    })?;
    if next > range.start {
        peer.sent_until = peer.sent_until.max(next);
        if round.is_none() && ack != Tick::ZERO {
            network.distribution.receipts.remove(&destination);
        }
    }
    peer.sending = (next < range.end).then_some(next..range.end);
    Ok(peer.sending.is_none())
}

fn write_forward<I: Input>(
    network: &mut Network<I>,
    destination: ClientId,
    source: ClientId,
    round: Option<u64>,
    packet: &mut Packet,
) -> Result<bool, SessionFailure> {
    let Some(origin) = network.peers.get(&source).filter(|p| p.binding()) else {
        return Ok(true);
    };
    let serial = origin.serial;
    let head = origin.rx.until;
    let peer = network.peers.get_mut(&destination).unwrap();
    let lane = peer.forward.get_mut(&source).unwrap();
    if lane.serial != serial || source == destination {
        return Ok(true);
    }
    let committed = peer.committed;
    let mut start = lane.origin.max(lane.acked);
    if committed {
        // The continuing pair can lack at most two assignment windows.
        // This is a retention floor, never evidence of an ACK or a send.
        start = start.max(head.history_start(HISTORY));
    }
    let Some(range) = due(&mut lane.sending, &mut lane.pending_send, start, head) else {
        return Ok(true);
    };
    let section = match round {
        Some(round) => Section::Trial(round, serial, range.start),
        None => Section::Copy(serial, range.start),
    };
    let frames = &network.peers[&source].rx.recent;
    if !committed && !frames.contains_key(&range.start) {
        return Ok(true);
    }
    let next = packet.run(section, range.clone(), |tick| {
        let bytes = frames.get(&tick)?;
        Some((bytes, wire::frame_expansion(bytes)?))
    })?;
    let lane = network
        .peers
        .get_mut(&destination)
        .unwrap()
        .forward
        .get_mut(&source)
        .unwrap();
    if range.start <= lane.sent_until {
        lane.sent_until = lane.sent_until.max(next);
    }
    lane.sending = (next < range.end).then_some(next..range.end);
    Ok(lane.sending.is_none())
}

fn shortcut_packet<I: Input>(
    network: &mut Network<I>,
    destination: ClientId,
    turn: &mut Turn,
) -> Option<Vec<u8>> {
    if network.learner.is_some() {
        return None;
    }
    let peer = network.peers.get_mut(&destination)?;
    let mut packet = Packet::new(network.key.serial.max(peer.serial), network.options);

    // Include the entire opening delay fill. The first sample is a
    // delta against the last default input, which need not encode as zero.
    // If those records have expired, send only recent inputs.
    if let Some(range) = peer.opening.take()
        && network.output.records.contains_key(&range.start)
    {
        let next = packet
            .run(
                Section::Copy(network.key.serial, range.start),
                range.clone(),
                |tick| {
                    let record = network.output.records.get(&tick)?;
                    Some((&record.bytes, record.decoded_len))
                },
            )
            .ok()?;
        if next < range.end {
            peer.opening = Some(next..range.end);
        }
        turn.direct = Some((peer.serial, next));
        return Some(packet.bytes);
    }
    let newest = network.output.until.checked_sub(1)?;
    let current = network.output.records.get(&newest)?;
    let mut start = newest;
    if let Some(previous) = newest.checked_sub(1)
        && let Some(prior) = network.output.records.get(&previous)
    {
        let header = Section::Copy(network.key.serial, previous)
            .bytes(&mut [0; 32])
            .len();
        if packet.bytes.len() + header + 1 + prior.bytes.len() + current.bytes.len()
            <= network.options.target_bytes
            && prior.decoded_len + current.decoded_len <= wire::MAX_DECODED
        {
            start = previous;
        }
    }
    let next = packet
        .run(
            Section::Copy(network.key.serial, start),
            start..network.output.until,
            |tick| {
                let record = network.output.records.get(&tick)?;
                Some((&record.bytes, record.decoded_len))
            },
        )
        .ok()?;
    turn.direct = Some((peer.serial, next));
    (next == network.output.until).then_some(packet.bytes)
}

struct Incoming<'a> {
    section: Section,
    run: Option<wire::Run<'a>>,
}

impl<'a> Incoming<'a> {
    fn read(
        mut data: &'a [u8],
        generation: u64,
        authority: Option<(u64, ClientId)>,
        budget: &mut wire::Budget,
    ) -> Option<Vec<Self>> {
        let ((0, tag), rest) = postcard::take_from_bytes::<(u8, u64)>(data).ok()? else {
            return None;
        };
        if tag != generation || tag == 0 || rest.is_empty() {
            return None;
        }
        data = rest;
        let mut items = Vec::new();
        while !data.is_empty() {
            if items.len() == wire::PACKET_RECORDS as usize {
                return None;
            }
            let (section, rest) = postcard::take_from_bytes::<Section>(data).ok()?;
            data = rest;
            let run = match section {
                Section::Have(..) | Section::TrialHave(..) => None,
                Section::Primary(serial, start, _)
                | Section::Copy(serial, start)
                | Section::Trial(_, serial, start) => {
                    let (&count, frames) = data.split_first()?;
                    let marker_owner = authority.filter(|&(s, _)| serial == s).map(|(_, id)| id);
                    let (run, rest) =
                        wire::Run::read(start, frames, Some(count), marker_owner, budget)?;
                    data = rest;
                    Some(run)
                }
            };
            items.push(Self { section, run });
        }
        // A decision inside the authority's run can install another origin
        // in this very packet. A yet-unknown origin otherwise waits for retry.
        if let Some((authority, _)) = authority {
            items.sort_by_key(|item| {
                !matches!(item.section, Section::Primary(..))
                    && !matches!(item.section, Section::Trial(_, serial, _) if serial == authority)
            });
        }
        Some(items)
    }
}

pub(super) fn receive_distribution<I: Input>(
    network: &mut Network<I>,
    now: Duration,
    id: ClientId,
    data: &[u8],
) -> bool {
    let Some(sender) = network.peers.get(&id) else {
        return false;
    };
    if network.key.serial == 0 || data.len() > network.options.max_bytes {
        return false;
    }
    let from_host = id == network.authority;
    let direct = !from_host && network.local != network.authority;
    if direct {
        // The sender can only open this shortcut after seeing our Won
        // or marker. Its copy can beat both to us. Keep it private in
        // the same decoder; only the authority can promote us.
        if let Some(learner) = &network.learner {
            if !sender.trial.as_ref().is_some_and(|t| learner.ready_for(t)) {
                return false;
            }
        } else if !sender.binding() {
            return false;
        }
    }
    let serial = sender.serial;
    let mut budget = wire::Budget::default();
    let authority = (from_host && network.options.joining.is_some()).then_some((serial, id));
    let Some(items) = Incoming::read(data, network.key.serial.max(serial), authority, &mut budget)
    else {
        return false;
    };

    let mut contact = false;
    for item in items {
        let (source_serial, round, ack) = match item.section {
            Section::Have(source, until) if !direct => {
                contact |= have(network, id, source, None, until);
                continue;
            }
            Section::TrialHave(round, source, until) if network.local == network.authority => {
                contact |= have(network, id, source, Some(round), until);
                continue;
            }
            Section::Primary(s, _, ack) if s == serial && !direct => (s, None, Some(ack)),
            Section::Copy(s, _) if (direct && s == serial) || (from_host && s != serial) => {
                (s, None, None)
            }
            Section::Trial(round, s, _) if from_host => {
                (s, Some(round), (s == serial).then_some(Tick::ZERO))
            }
            _ => continue,
        };

        // A forwarded run belongs to the original guest's decoder.
        // The physical sender still gets credit for contact below.
        let source = if source_serial == serial {
            id
        } else {
            let Some((&source, _)) = network
                .peers
                .iter()
                .find(|(_, p)| p.serial == source_serial)
            else {
                continue;
            };
            source
        };
        let Some(peer) = network.peers.get_mut(&source) else {
            continue;
        };
        let Some(period) = peer.period else { continue };
        let Some(run) = item.run else { continue };
        if run.start < period.first
            || (network.local != network.authority
                && peer.trial.as_ref().is_some_and(|t| run.start < t.cut))
            || round.is_some_and(|r| peer.trial.as_ref().is_none_or(|t| t.round != r))
            || (!peer.committed && network.learner.is_none())
            || ack.is_some_and(|a| a > peer.sent_until)
        {
            continue;
        }

        // A primary run can extend at most LEAD ticks beyond the sender's
        // receipt or our first input tick, whichever is later. An authority
        // trial predates our first input, so it uses zero. Copies carry
        // no receipt to narrow the limit.
        let limit = if let Some(local) = network.period {
            let limit = network.output.until.window_end(LEAD);
            ack.map_or(limit, |a| limit.min(a.max(local.first).window_end(LEAD)))
        } else {
            let Some(cut) = peer.trial.as_ref().map(|t| t.cut).or(network.bootstrap) else {
                continue;
            };
            cut.window_end(LEAD + HISTORY)
        };

        let before = peer.rx.until;
        let held = peer.rx.held_runs();
        let path = match item.section {
            Section::Copy(..) if direct => Some(wire::Path::Shortcut),
            Section::Copy(..) => Some(wire::Path::Relay),
            _ => None,
        };
        let values = peer.rx.accept_run::<I>(
            run,
            path,
            limit,
            ack.unwrap_or_default(),
            &mut peer.acked,
            &mut budget,
        );
        if direct
            && network.learner.is_some()
            && (peer.rx.until > before || peer.rx.held_runs() > held)
            && let Some(trial) = &mut peer.trial
        {
            trial.mixed = true;
        }
        let Some(values) = values else { continue };
        contact = true;
        if !values.is_empty() {
            network.accepted(source, before, values);
        }
        receipt(network, source);
    }
    if contact {
        // A relay retry proves contact with the physical authority only.
        if let Some(peer) = network.peers.get_mut(&id).filter(|p| p.serial == serial) {
            peer.stats.last_received = peer.stats.last_received.max(Some(now));
        }
        network.retire_records();
    }
    contact
}

fn have<I: Input>(
    network: &mut Network<I>,
    id: ClientId,
    source: u64,
    round: Option<u64>,
    until: Tick,
) -> bool {
    let peer = &network.peers[&id];
    match round {
        Some(r) if peer.trial.as_ref().is_none_or(|t| t.round != r) => return false,
        None if !peer.committed => return false,
        _ => (),
    }
    if source == network.key.serial {
        if until > peer.sent_until {
            return false;
        }
        let peer = network.peers.get_mut(&id).unwrap();
        peer.acked = peer.acked.max(until);
        return true;
    }
    if network.local != network.authority {
        return false;
    }
    let Some((&origin, lane)) = peer.forward.iter().find(|(_, lane)| lane.serial == source) else {
        return false;
    };
    let Some(original) = network
        .peers
        .get(&origin)
        .filter(|p| p.serial == source && p.binding())
    else {
        return false;
    };
    // A shortcut cannot give a recipient more than the owner has
    // assigned. That owner still depends on the authority's inputs.
    if until < lane.origin
        || until > original.rx.until.window_end(HISTORY)
        || (!peer.committed && until > lane.sent_until)
    {
        return false;
    }
    // The recipient may have won a shortcut race. Its possession says
    // nothing about the authority's own decoder, archive or sent range.
    let held = until.min(original.rx.until);
    let lane = network
        .peers
        .get_mut(&id)
        .unwrap()
        .forward
        .get_mut(&origin)
        .unwrap();
    lane.acked = lane.acked.max(held);
    true
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        admission::Marker,
        tests::{A, B, Byte},
    };

    const C: ClientId = ClientId(11);

    fn seat(local: ClientId) -> (Rollback<Byte>, Network<Byte>) {
        Rollback::online(
            local,
            A,
            [A, B, C].into_iter().filter(|&id| id != local),
            Options {
                target_bytes: 64,
                max_bytes: 64,
                ..Options::default()
            },
        )
        .unwrap()
    }

    #[test]
    fn shortcut_is_actual_but_its_receipt_does_not_fill_the_host_gap() {
        let (_, mut a) = seat(A);
        let (mut game, mut b) = seat(B);
        let (_, mut c) = seat(C);
        b.peers.get_mut(&C).unwrap().shortcut = true;
        b.apply(
            game.advance_tick([], || Byte(7))
                .unwrap()
                .assignments
                .unwrap(),
        );
        let upload = pop_distribution(&mut b).unwrap();
        let direct = pop_distribution(&mut b).unwrap();
        assert_eq!((upload.destination, direct.destination), (A, C));
        assert!(receive_distribution(
            &mut c,
            Duration::ZERO,
            B,
            &direct.bytes
        ));
        assert_eq!(c.drain_updates().count(), 1);
        let possession = pop_distribution(&mut c).unwrap();
        assert_eq!(possession.destination, A);
        assert!(receive_distribution(
            &mut a,
            Duration::ZERO,
            C,
            &possession.bytes
        ));
        assert_eq!(a.peers[&C].forward[&B].acked, Tick::ZERO);
        assert_eq!(a.peers[&B].rx.until, Tick::ZERO);
        assert!(pop_distribution(&mut a).is_none());

        assert!(receive_distribution(&mut a, RESEND, B, &upload.bytes));
        let relay = std::iter::from_fn(|| pop_distribution(&mut a))
            .find(|d| d.destination == C)
            .unwrap();
        assert!(receive_distribution(&mut c, RESEND, A, &relay.bytes));
        assert_eq!(c.drain_updates().count(), 0);
        assert_eq!(c.peers[&B].stats.last_received, Some(Duration::ZERO));
        assert_eq!(c.peers[&A].stats.last_received, Some(RESEND));
        assert!(receive_distribution(
            &mut a,
            RESEND,
            C,
            &pop_distribution(&mut c).unwrap().bytes
        ));
        assert_eq!(a.peers[&C].forward[&B].acked, Tick(1));
    }

    #[test]
    fn frozen_route_retries_both_hops_and_lost_final_receipt() {
        let (_, mut a) = seat(A);
        let (mut game, mut b) = seat(B);
        let (_, mut c) = seat(C);
        b.apply(
            game.advance_tick([], || Byte(9))
                .unwrap()
                .assignments
                .unwrap(),
        );
        assert_eq!(pop_distribution(&mut b).unwrap().destination, A);
        assert!(pop_distribution(&mut b).is_none());
        b.handle_timeout(RESEND);
        assert!(receive_distribution(
            &mut a,
            RESEND,
            B,
            &pop_distribution(&mut b).unwrap().bytes
        ));
        let dropped = std::iter::from_fn(|| pop_distribution(&mut a)).count();
        assert_eq!(dropped, 2); // Bob's ACK and Charlie's relay.
        for i in 2..=3 {
            let now = RESEND * i;
            a.handle_timeout(now);
            let packet = pop_distribution(&mut a).unwrap();
            assert_eq!(packet.destination, C);
            assert!(receive_distribution(&mut c, now, A, &packet.bytes));
            assert_eq!(c.drain_updates().count(), usize::from(i == 2));
            let ack = pop_distribution(&mut c).unwrap();
            assert_eq!(ack.destination, A);
            if i == 3 {
                assert!(receive_distribution(&mut a, now, C, &ack.bytes));
            }
        }
        a.handle_timeout(RESEND * 4);
        assert!(pop_distribution(&mut a).is_none());
    }

    #[test]
    fn new_retry_deadlines_cannot_restart_or_starve_an_interrupted_sweep() {
        let (mut ra, mut a) = seat(A);
        let (mut rb, mut b) = seat(B);
        let (_, mut c) = seat(C);
        for (sim, net) in [(&mut ra, &mut a), (&mut rb, &mut b)] {
            sim.set_target_input_delay(127).unwrap();
            net.apply(
                sim.advance_tick([], || Byte(12))
                    .unwrap()
                    .assignments
                    .unwrap(),
            );
        }
        while let Some(upload) = pop_distribution(&mut b) {
            assert!(receive_distribution(
                &mut a,
                Duration::ZERO,
                B,
                &upload.bytes
            ));
        }

        // Only one writable packet at each deadline. Drop all return ACKs.
        for i in 1..=80 {
            let now = RESEND * i;
            a.handle_timeout(now);
            let packet = pop_distribution(&mut a).unwrap();
            assert!(packet.bytes.len() <= 64);
            if packet.destination == C {
                assert!(receive_distribution(&mut c, now, A, &packet.bytes));
            }
            if [A, B].iter().all(|id| c.peers[id].rx.until == Tick(128)) {
                break;
            }
        }
        assert_eq!(c.peers[&A].rx.until, Tick(128));
        assert_eq!(c.peers[&B].rx.until, Tick(128));
        assert_eq!(a.peers[&C].forward[&B].acked, Tick(0));
    }

    #[test]
    fn trial_and_marker_fit_at_minimum_mtu() {
        let options = Options {
            target_bytes: 64,
            max_bytes: 64,
            ..Options::default()
        };
        let start = Tick(u32::MAX - 1);
        let max = u64::MAX;
        let marker = Marker {
            key: Key {
                id: ClientId(max),
                serial: max,
            },
            lead: 0,
            prefix: 0,
        };
        let record = wire::Record::new(start, &[], &[4], 64, true, Some(marker)).unwrap();
        let mut packet = Packet::new(max, options);
        let end = Tick(u32::MAX);
        assert_eq!(
            packet
                .run(Section::Trial(max, max, start), start..end, |_| Some((
                    &record.bytes,
                    1
                )))
                .unwrap(),
            end
        );
        assert_eq!(packet.bytes.len(), 64);
        assert!(!packet.receipt(Section::Have(max, end)));
        assert!(
            Incoming::read(
                &packet.bytes,
                max,
                Some((max, A)),
                &mut wire::Budget::default()
            )
            .is_some()
        );
    }

    #[test]
    fn every_run_shares_one_work_budget() {
        for (size, count) in [(1, 128), (wire::MAX_DECODED, 1)] {
            let record =
                wire::Record::new(Tick::ZERO, &[], &vec![0; size], 1200, false, None).unwrap();
            let mut packet = Packet::new(1, Options::default());
            let end = Tick(count);
            assert_eq!(
                packet
                    .run(Section::Copy(2, Tick::ZERO), Tick::ZERO..end, |_| Some((
                        &record.bytes,
                        size
                    )))
                    .unwrap(),
                end
            );
            let extra = wire::Record::new(Tick::ZERO, &[], &[1], 1200, false, None).unwrap();
            let section = Section::Copy(3, Tick::ZERO);
            assert_eq!(
                packet
                    .run(section, Tick::ZERO..Tick(1), |_| Some((&extra.bytes, 1)))
                    .unwrap(),
                Tick::ZERO
            );
            assert!(Incoming::read(&packet.bytes, 1, None, &mut wire::Budget::default()).is_some());
            packet.bytes.extend_from_slice(section.bytes(&mut [0; 32]));
            packet.bytes.push(1);
            packet.bytes.extend_from_slice(&extra.bytes);
            assert!(Incoming::read(&packet.bytes, 1, None, &mut wire::Budget::default()).is_none());
        }
    }
}
