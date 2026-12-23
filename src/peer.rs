use super::*;
const RESEND: Duration = Duration::from_millis(100);
const PROBE: Duration = Duration::from_millis(250);

#[derive(Clone, Copy, Debug, Default)]
pub struct NetworkStats {
    pub round_trip: Option<Duration>,
    pub tick_advantage: f64,
    pub send_queue_len: u32,
}
#[derive(Default)]
pub(super) struct Peer {
    pub acked: u32,
    rx: wire::Receiver,
    retry: Duration,
    probe: Duration,
    probes: VecDeque<(Duration, u32)>,
    last_seen: Option<Duration>,
    interrupted: bool,
    stats: NetworkStats,
    checksums: BTreeMap<u32, u128>,
}
impl Peer {
    pub fn send(
        &self,
        output: &wire::Output,
        destination: ClientId,
        target: usize,
        queue: &mut VecDeque<Datagram>,
    ) {
        output.packets(self.acked, self.rx.until, target, |bytes| {
            queue.push_back(Datagram { destination, bytes })
        });
    }
    fn observe(
        &mut self,
        sent: Duration,
        now: Duration,
        start: u32,
        remote: u32,
        end: u32,
        timeout: Duration,
    ) -> bool {
        let Some(rtt) = now.checked_sub(sent) else {
            return false;
        };
        let Some(index) = self.probes.iter().position(|&p| p == (sent, start)) else {
            return false;
        };
        if rtt > timeout || remote.abs_diff(end) > 2 * WINDOW {
            return false;
        }
        self.probes.drain(..=index);
        let advantage = (i64::from(start) + i64::from(end) - 2 * i64::from(remote)) as f64 / 2.;
        if let Some(last) = self.stats.round_trip {
            self.stats.tick_advantage += 0.15 * (advantage - self.stats.tick_advantage);
            self.stats.round_trip = Some(last - last / 4 + rtt / 4);
        } else {
            self.stats.round_trip = Some(rtt);
            self.stats.tick_advantage = advantage;
        }
        true
    }
}
impl<I: Input> Session<I> {
    pub fn network_stats(&self, id: ClientId) -> Option<NetworkStats> {
        let p = self.peers.get(&id)?;
        Some(NetworkStats {
            send_queue_len: self.output.until - p.acked,
            ..p.stats
        })
    }
    pub fn tick_advantage(&self) -> f64 {
        self.peers
            .values()
            .filter(|p| p.stats.round_trip.is_some())
            .map(|p| p.stats.tick_advantage)
            .reduce(f64::max)
            .unwrap_or_default()
    }
    pub fn pop_event(&mut self) -> Option<Event> {
        self.events.pop_front()
    }
    pub fn pop_outgoing(&mut self) -> Option<Datagram> {
        self.outgoing.pop_front()
    }
    /// Supply authenticated source IDs. Ignore invalid datagrams. Drain responses
    /// after each receive call, including while simulation is in progress.
    pub fn receive(&mut self, now: Duration, id: ClientId, data: &[u8]) {
        if data.len() > self.options.max_bytes {
            return;
        }
        let Some(peer) = self.peers.get_mut(&id) else {
            return;
        };
        let Ok((header, rest)) = postcard::take_from_bytes::<Header>(data) else {
            return;
        };
        let mut reply = None;
        match header {
            Header::Inputs { start, ack } if ack <= self.output.until => {
                let Some(values) =
                    peer.rx
                        .accept::<I>(start, rest, self.next.saturating_add(WINDOW))
                else {
                    return;
                };
                let stream = self.streams.get_mut(&id).unwrap();
                if !values.is_empty() {
                    stream.prediction = None;
                }
                stream.actual.extend(values);
                stream.until = peer.rx.until;
                peer.acked = peer.acked.max(ack);
                reply = Some(Header::Ack(stream.until));
            }
            _ if !rest.is_empty() => return,
            Header::Checksum { tick, value }
                if tick != 0
                    && tick.abs_diff(self.next) <= 2 * WINDOW
                    && self
                        .options
                        .checksum_interval
                        .is_some_and(|n| tick.is_multiple_of(n)) =>
            {
                peer.checksums.entry(tick).or_insert(value);
            }
            Header::Departure { client, until }
                if client != self.local && client != id && self.streams.contains_key(&client) =>
            {
                if let Err(err) = self.depart(client, until) {
                    self.error = Some(err);
                }
                return;
            }
            Header::Ack(ack) if ack <= self.output.until => peer.acked = peer.acked.max(ack),
            Header::Ping { sent, tick } if tick.abs_diff(self.next) <= 2 * WINDOW => {
                reply = Some(Header::Pong {
                    sent,
                    tick,
                    remote: self.next,
                })
            }
            Header::Pong { sent, tick, remote } => {
                if !peer.observe(
                    sent,
                    now,
                    tick,
                    remote,
                    self.next,
                    self.options.disconnect_timeout,
                ) {
                    return;
                }
            }
            _ => return,
        }
        if let Some(packet) = reply {
            self.outgoing.push_back(Datagram {
                destination: id,
                bytes: packet.bytes(),
            });
        }
        if peer.interrupted {
            self.events.push_back(Event::Resumed(id));
            peer.interrupted = false;
        }
        peer.last_seen = Some(now);
    }

    // Do not publish the result of an outstanding batch. A received checksum
    // may also precede the actual inputs that make its snapshot authoritative.
    pub(super) fn publish_checksums(&mut self) {
        let oldest = self
            .next
            .saturating_sub((self.rollback_need() as u32).max(2 * WINDOW));
        self.checksums.retain(|&tick, _| tick >= oldest);
        let Some(interval) = self.options.checksum_interval else {
            return;
        };
        for (&client, peer) in &mut self.peers {
            for (&tick, &value) in self.checksums.range((
                std::ops::Bound::Excluded(self.published),
                std::ops::Bound::Included(self.confirmed),
            )) {
                if tick.is_multiple_of(interval) {
                    self.outgoing.push_back(Datagram {
                        destination: client,
                        bytes: Header::Checksum { tick, value }.bytes(),
                    });
                }
            }
            while let Some((&tick, &remote)) = peer.checksums.first_key_value() {
                if tick > self.confirmed {
                    break;
                }
                peer.checksums.pop_first();
                if let Some(&local) = self.checksums.get(&tick)
                    && local != remote
                {
                    self.events.push_back(Event::Desync {
                        client,
                        tick: Tick(tick),
                        local,
                        remote,
                    });
                }
            }
        }
        self.published = self.confirmed;
    }
    /// End a stream at the end of its received prefix. Reports of a shorter
    /// prefix cannot revoke already confirmed inputs: fail instead of attempting
    /// a rollback beyond the application's retained timeline.
    pub fn disconnect(&mut self, id: ClientId) -> Result<(), Error> {
        if !self.peers.contains_key(&id) {
            return Err(Error::InvalidClient);
        }
        self.depart(id, self.streams[&id].until)
    }
    fn depart(&mut self, id: ClientId, reported: u32) -> Result<(), Error> {
        let stream = self.streams.get_mut(&id).unwrap();
        let until = stream.until.min(reported);
        if stream.left.is_some_and(|old| old <= until) {
            return Ok(());
        }
        if until < self.confirmed {
            return Err(Error::HistoryUnavailable);
        }
        stream.left = Some(until);
        if self.peers.remove(&id).is_some() {
            self.events.push_back(Event::Disconnected(id));
        }
        self.outgoing.retain(|d| d.destination != id);
        for &destination in self.peers.keys() {
            self.outgoing.push_back(Datagram {
                destination,
                bytes: Header::Departure { client: id, until }.bytes(),
            });
        }
        Ok(())
    }
    pub fn next_timeout(&self) -> Option<Duration> {
        let timeout = self.options.disconnect_timeout;
        self.peers
            .values()
            .map(|peer| {
                let deadline = peer
                    .last_seen
                    .map(|last| {
                        last.saturating_add(if peer.interrupted {
                            timeout
                        } else {
                            timeout / 2
                        })
                    })
                    .unwrap_or_default();
                deadline.min(peer.probe).min(peer.retry)
            })
            .min()
    }
    pub fn handle_timeout(&mut self, now: Duration) {
        let timeout = self.options.disconnect_timeout;
        let mut lost = Vec::new();
        for (&id, peer) in &mut self.peers {
            let last = *peer.last_seen.get_or_insert(now);
            if now.saturating_sub(last) >= timeout {
                lost.push(id);
                continue;
            }
            if now.saturating_sub(last) >= timeout / 2 && !peer.interrupted {
                self.events.push_back(Event::Interrupted {
                    client: id,
                    deadline: last.saturating_add(timeout),
                });
                peer.interrupted = true;
            }
            if now >= peer.retry {
                peer.send(
                    &self.output,
                    id,
                    self.options.target_bytes,
                    &mut self.outgoing,
                );
                peer.retry = now.saturating_add(RESEND);
            }
            if now >= peer.probe {
                if peer.probes.len() >= 32 {
                    peer.probes.pop_front();
                }
                peer.probes.push_back((now, self.next));
                let bytes = Header::Ping {
                    sent: now,
                    tick: self.next,
                }
                .bytes();
                self.outgoing.push_back(Datagram {
                    destination: id,
                    bytes,
                });
                peer.probe = now.saturating_add(PROBE);
            }
        }
        for id in lost {
            if let Err(err) = self.disconnect(id) {
                self.error = Some(err);
            }
        }
    }
}
