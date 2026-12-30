//! Each guest uses TCP and UDP to the original host. Guests can also send
//! copies of their own inputs to selected peers on the same UDP socket.
use super::{CLIENTS, Controls, DELAY, Result, channel::*, world::Timeline};
use ggrsx::{Admission, ClientId, Network, Route};
use std::{
    collections::BTreeMap,
    io,
    net::{Ipv4Addr, SocketAddr, TcpListener, TcpStream, UdpSocket},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

// Every datagram identifies this game, even after a port has been reused.
pub const MAX_GAME_BYTES: usize = 65_507 - 8;

const SETUP_TIMEOUT: Duration = Duration::from_secs(10);

pub struct Link {
    socket: UdpSocket,
    token: [u8; 8],
    pub local: ClientId,
    pub authority: ClientId,
    // Outgoing preferences, not a list of connected players.
    shortcuts: Vec<ClientId>,
    // Empty on a newcomer, which learns the roster from the game.
    pub initial: Vec<ClientId>,
    listener: Option<TcpListener>,
    pending: Vec<Channel>,
    channels: BTreeMap<ClientId, Channel>,
    pub snapshot: Option<Vec<u8>>,
}

impl Link {
    pub fn bind(
        mut ports: Vec<ClientId>,
        join: bool,
        mut shortcuts: Vec<ClientId>,
    ) -> Result<Self> {
        if !(1..=CLIENTS).contains(&ports.len()) || (join && ports.len() != 2) {
            return Err("Usage: box_game [--headless] [--direct GUEST] (LOCAL [PEERS...] | --join LOCAL HOST)".into());
        }
        let local = ports[0];
        let requested_host = join.then(|| ports[1]);
        ports.sort_unstable();
        if ports[0].0 == 0 || ports.windows(2).any(|pair| pair[0] == pair[1]) {
            return Err("Choose distinct nonzero ports".into());
        }
        let authority = requested_host.unwrap_or(ports[0]);

        shortcuts.sort_unstable();
        shortcuts.dedup();
        if shortcuts
            .iter()
            .any(|&id| local == authority || id == local || id == authority || id.0 == 0)
        {
            return Err("Use --direct only between two different guest ports".into());
        }
        if shortcuts.len() > CLIENTS - 2 {
            return Err("Too many direct destinations for one guest".into());
        }

        let socket = UdpSocket::bind(address(local)?)?;
        socket.set_nonblocking(true)?;
        let listener = if local == authority {
            let listener = TcpListener::bind(address(local)?)?;
            listener.set_nonblocking(true)?;
            Some(listener)
        } else {
            None
        };
        Ok(Self {
            socket,
            token: [0; 8],
            local,
            authority,
            shortcuts,
            initial: if join { Vec::new() } else { ports },
            listener,
            pending: Vec::new(),
            channels: BTreeMap::new(),
            snapshot: None,
        })
    }

    pub async fn connect(&mut self, wait: impl AsyncFn()) -> Result<()> {
        if self.local != self.authority {
            return self.connect_guest(wait).await;
        }

        // Wait for the agreed starting roster only. Keep listening during play.
        let roster = postcard::to_allocvec(&self.initial)?;
        while self.channels.len() + 1 < self.initial.len() {
            for (id, hello, channel) in self.accept(INITIAL)? {
                if hello == roster && self.initial.contains(&id) && id != self.local {
                    self.channels.entry(id).or_insert(channel);
                } else {
                    eprintln!("Rejected inconsistent starting roster from {}", id.0);
                }
            }
            wait().await;
        }

        let token = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos() as u64;
        self.token = token.to_le_bytes();
        for channel in self.channels.values_mut() {
            channel.queue(TOKEN, &self.token);
        }
        Ok(())
    }

    async fn connect_guest(&mut self, wait: impl AsyncFn()) -> Result<()> {
        let start = Instant::now();
        let mut retry = start;
        let stream = loop {
            if self.initial.is_empty() && start.elapsed() >= SETUP_TIMEOUT {
                return Err("Could not connect to the host".into());
            }
            if Instant::now() >= retry {
                match TcpStream::connect_timeout(
                    &address(self.authority)?,
                    Duration::from_millis(5),
                ) {
                    Ok(stream) => break stream,
                    Err(e)
                        if matches!(
                            e.kind(),
                            io::ErrorKind::ConnectionRefused | io::ErrorKind::TimedOut
                        ) =>
                    {
                        retry = Instant::now() + Duration::from_millis(200);
                    }
                    Err(e) => return Err(e.into()),
                }
            }
            wait().await;
        };

        let mut channel = Channel::new(stream)?;
        let mut hello = postcard::to_allocvec(&self.local)?;
        if self.initial.is_empty() {
            channel.queue(JOIN, &hello);
        } else {
            hello.extend(postcard::to_allocvec(&self.initial)?);
            channel.queue(INITIAL, &hello);
        }
        loop {
            if self.initial.is_empty() && channel.opened.elapsed() >= SETUP_TIMEOUT {
                return Err("Timed out waiting for the host".into());
            }
            if channel.flush(&mut 4)? {
                match channel.read(&mut 4) {
                    Ok(Some((TOKEN, bytes))) => {
                        self.token = bytes.as_slice().try_into()?;
                        self.channels.insert(self.authority, channel);
                        return Ok(());
                    }
                    Ok(None) => (),
                    Ok(Some(_)) => return Err("Expected a session token".into()),
                    Err(error) => return Err(format!("Host closed during setup: {error}").into()),
                }
            }
            wait().await;
        }
    }

    // Slow handshakes share neither a queue nor a read budget with players.
    fn accept(&mut self, expected: u8) -> Result<Vec<(ClientId, Vec<u8>, Channel)>> {
        let Some(listener) = &self.listener else {
            return Ok(Vec::new());
        };
        for _ in 0..4 {
            if self.pending.len() >= CLIENTS {
                break;
            }
            match listener.accept() {
                Ok((stream, _)) => {
                    if let Ok(channel) = Channel::new(stream) {
                        self.pending.push(channel);
                    }
                }
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                Err(e) if e.kind() == io::ErrorKind::ConnectionAborted => continue,
                Err(e) => return Err(e.into()),
            }
        }

        let mut ready = Vec::new();
        for index in (0..self.pending.len()).rev() {
            let channel = &mut self.pending[index];
            if channel.opened.elapsed() >= SETUP_TIMEOUT {
                self.pending.swap_remove(index);
                continue;
            }
            let frame = channel.read(&mut 4);
            if matches!(frame, Ok(None)) {
                continue;
            }
            let channel = self.pending.swap_remove(index);
            if let Ok(Some((kind, bytes))) = frame
                && kind == expected
                && let Ok((id, rest)) = postcard::take_from_bytes::<ClientId>(&bytes)
                && address(id).is_ok()
            {
                ready.push((id, rest.to_vec(), channel));
            }
        }
        Ok(ready)
    }

    pub fn admit(&mut self, network: &mut Network<Controls>, timeline: &Timeline) -> Result<()> {
        for (id, rest, mut channel) in self.accept(JOIN)? {
            // Include writers draining a terminal notice in the bound. Do not
            // let their callbacks or snapshot jobs follow a reused port.
            if !rest.is_empty() || self.channels.contains_key(&id) || self.channels.len() >= CLIENTS
            {
                continue;
            }
            let policy = Admission {
                lead: 3,
                prefix: DELAY,
                max_lag: 16,
            };
            let tick = match network.prepare(id, policy) {
                Ok(tick) => tick,
                Err(error) => {
                    eprintln!("Refused {}: {error}", id.0);
                    continue;
                }
            };
            channel.queue(TOKEN, &self.token);
            match timeline.pin(tick) {
                Ok(bytes) if bytes.len() <= MAX_WORLD => {
                    eprintln!("Preparing {} from snapshot {tick}", id.0);
                    channel.snapshot = Some(bytes);
                }
                _ => {
                    eprintln!("Cannot export snapshot {tick} for {}", id.0);
                    network.cancel(id);
                }
            }
            self.channels.insert(id, channel);
        }
        Ok(())
    }

    pub fn send_game(&self, network: &mut Network<Controls>) -> Result<()> {
        // Every guest binds its own loopback port. Until both guests commit,
        // set_shortcut returns false. Retry on each pass to cover rejoins too.
        for &guest in &self.shortcuts {
            network.set_shortcut(guest, true);
        }

        // Leave excess retries for the next frame under sustained traffic.
        for _ in 0..512 {
            let Some(packet) = network.pop_datagram() else {
                break;
            };

            // ggrsx chooses the next hop and distributes inputs at the host.
            // Each packet needs exactly one send from us.
            let mut bytes = self.token.to_vec();
            bytes.extend_from_slice(&packet.bytes);
            match self.socket.send_to(&bytes, address(packet.destination)?) {
                Ok(_) => (),
                // A failed extra copy cannot interrupt the host path.
                Err(_) if self.shortcuts.contains(&packet.destination) => (),
                Err(e) if unavailable(&e) => (),
                Err(e) => return Err(e.into()),
            }
        }
        Ok(())
    }

    pub fn poll(
        &mut self,
        now: Duration,
        network: &mut Network<Controls>,
        importing: bool,
    ) -> Result<()> {
        self.channels.retain(|&id, channel| {
            if self.local == self.authority
                && network.route(id) == Some(Route::Preparing)
                && channel.opened.elapsed() >= Duration::from_secs(30)
                && network.cancel(id)
            {
                eprintln!("Preparation timed out for {}", id.0);
            }

            let mut budget = 64;
            while network.route(id).is_some() {
                match channel.read(&mut budget) {
                    Ok(Some((CONTROL, bytes))) => network.receive_reliable(id, &bytes),
                    Ok(Some((WORLD, bytes)))
                        if importing && id == self.authority && self.snapshot.is_none() =>
                    {
                        self.snapshot = Some(bytes);
                    }
                    Ok(None) => break,
                    _ => {
                        network.connection_lost(id);
                        return false;
                    }
                }
            }
            true
        });

        // Return to rendering even if unrelated packets keep arriving.
        let mut buffer = [0; 65_536];
        for _ in 0..256 {
            let (n, source) = match self.socket.recv_from(&mut buffer) {
                Ok(packet) => packet,
                Err(e) if unavailable(&e) => break,
                Err(e) => return Err(e.into()),
            };
            if source.ip() == Ipv4Addr::LOCALHOST && n >= 8 && buffer[..8] == self.token {
                // Report the socket sender even when the host carries several
                // players' inputs. A direct copy needs no reciprocal shortcut.
                network.receive_datagram(now, ClientId(source.port().into()), &buffer[8..n]);
            }
        }
        Ok(())
    }

    pub fn flush(&mut self, network: &mut Network<Controls>) -> bool {
        let mut drained = true;
        self.channels.retain(|&id, channel| {
            if network.route(id).is_none()
                && channel.closing.get_or_insert_with(Instant::now).elapsed()
                    >= Duration::from_secs(2)
            {
                network.connection_lost(id);
                return false;
            }
            let mut budget = 32;
            loop {
                match channel.flush(&mut budget) {
                    Ok(true) if budget > 0 => {
                        if let Some(bytes) = network.pop_reliable(id) {
                            channel.queue(CONTROL, &bytes);
                        } else if network.route(id) == Some(Route::Preparing)
                            && let Some(bytes) = channel.snapshot.take()
                        {
                            channel.queue(WORLD, &bytes);
                        } else {
                            return network.route(id).is_some();
                        }
                    }
                    Ok(_) => {
                        drained = false;
                        return true;
                    }
                    Err(_) => {
                        network.connection_lost(id);
                        return false;
                    }
                }
            }
        });
        drained
    }
}

fn address(id: ClientId) -> Result<SocketAddr> {
    let port = u16::try_from(id.0)?;
    if port == 0 {
        return Err("Port zero is not a client ID".into());
    }
    Ok(SocketAddr::from((Ipv4Addr::LOCALHOST, port)))
}

// Some UDP stacks report an ICMP port-unreachable response on the next
// socket operation. Keep TCP in charge of detecting an actual departure.
fn unavailable(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::ConnectionReset
            | io::ErrorKind::ConnectionRefused
            | io::ErrorKind::WouldBlock
    )
}
