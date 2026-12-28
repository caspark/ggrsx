//! UDP carries gameplay. TCP establishes a fresh session
//! token and carries the session's reliable messages after startup.
use ggrsx::{ClientId, Input, Network};
use std::{
    collections::BTreeMap,
    io::{self, Read, Write},
    net::{Ipv4Addr, SocketAddr, TcpListener, TcpStream, UdpSocket},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use super::Result;

// Every datagram identifies this game, even after a port has been reused.
pub const MAX_GAME_BYTES: usize = 65_507 - 8;

/// Keep at most one partial message in each direction. TCP can split a length
/// prefix across reads and accept just part of a write on a busy connection.
struct Channel {
    stream: TcpStream,
    incoming: Vec<u8>,
    outgoing: Vec<u8>,
    written: usize,
}

impl Channel {
    fn new(stream: TcpStream) -> io::Result<Self> {
        stream.set_nonblocking(true)?;
        stream.set_nodelay(true)?;
        Ok(Self {
            stream,
            incoming: Vec::new(),
            outgoing: Vec::new(),
            written: 0,
        })
    }

    fn read(&mut self) -> io::Result<Option<Vec<u8>>> {
        loop {
            let needed = if self.incoming.len() < 2 {
                2
            } else {
                2 + u16::from_be_bytes([self.incoming[0], self.incoming[1]]) as usize
            };
            if self.incoming.len() == needed {
                let frame = self.incoming[2..].to_vec();
                self.incoming.clear();
                return Ok(Some(frame));
            }

            let mut buf = [0; 4096];
            let count = buf.len().min(needed - self.incoming.len());
            match self.stream.read(&mut buf[..count]) {
                Ok(0) => return Err(io::ErrorKind::UnexpectedEof.into()),
                Ok(n) => self.incoming.extend_from_slice(&buf[..n]),
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => return Ok(None),
                Err(e) => return Err(e),
            }
        }
    }

    fn queue(&mut self, bytes: &[u8]) {
        let len = u16::try_from(bytes.len()).expect("session messages fit a two-byte length");
        self.outgoing.extend_from_slice(&len.to_be_bytes());
        self.outgoing.extend_from_slice(bytes);
    }

    fn flush(&mut self) -> io::Result<bool> {
        while self.written < self.outgoing.len() {
            match self.stream.write(&self.outgoing[self.written..]) {
                Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
                Ok(n) => self.written += n,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => return Ok(false),
                Err(e) => return Err(e),
            }
        }

        self.outgoing.clear();
        self.written = 0;
        Ok(true)
    }
}

/// The ports double as client IDs. All clients know the full roster, but
/// guests only open a TCP connection to the lowest port, the authority.
pub struct Link {
    socket: UdpSocket,
    token: [u8; 8],
    pub local: ClientId,
    pub authority: ClientId,
    pub roster: Vec<ClientId>,
    channels: BTreeMap<ClientId, Channel>,
}

impl Link {
    pub fn bind(mut roster: Vec<ClientId>) -> Result<Self> {
        if !(2..=3).contains(&roster.len()) {
            return Err(
                "Usage: box_game [--headless] LOCAL_PORT PEER_PORT [OTHER_PEER_PORT]".into(),
            );
        }
        let local = roster[0];
        roster.sort_unstable();
        if roster[0].0 == 0 || roster.windows(2).any(|pair| pair[0] == pair[1]) {
            return Err("Choose distinct nonzero ports".into());
        }

        let socket = UdpSocket::bind(address(local))?;
        socket.set_nonblocking(true)?;
        Ok(Self {
            socket,
            token: [0; 8],
            local,
            authority: roster[0],
            roster,
            channels: BTreeMap::new(),
        })
    }

    pub async fn connect(&mut self, wait: impl AsyncFn()) -> Result<()> {
        if self.local == self.authority {
            let listener = TcpListener::bind(address(self.local))?;
            listener.set_nonblocking(true)?;
            while self.channels.len() + 1 < self.roster.len() {
                let stream = match listener.accept() {
                    Ok((stream, _)) => stream,
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                        wait().await;
                        continue;
                    }
                    Err(e) => return Err(e.into()),
                };

                let mut channel = Channel::new(stream)?;
                let hello = read_setup(&mut channel, &wait).await?;
                let (id, roster) = postcard::take_from_bytes::<ClientId>(&hello)?;
                if roster != postcard::to_allocvec(&self.roster)?
                    || id == self.local
                    || !self.roster.contains(&id)
                    || self.channels.contains_key(&id)
                {
                    return Err("The clients disagree on which ports are playing".into());
                }
                self.channels.insert(id, channel);
            }

            // Do not send the start signal until all UDP sockets are bound.
            let token = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos() as u64;
            self.token = token.to_le_bytes();
            for channel in self.channels.values_mut() {
                send_setup(channel, &self.token, &wait).await?;
            }
        } else {
            let mut retry = Instant::now();
            let stream = loop {
                if Instant::now() >= retry {
                    match TcpStream::connect_timeout(
                        &address(self.authority),
                        Duration::from_millis(5),
                    ) {
                        Ok(stream) => break stream,
                        Err(e)
                            if matches!(
                                e.kind(),
                                io::ErrorKind::ConnectionRefused | io::ErrorKind::TimedOut
                            ) =>
                        {
                            retry = Instant::now() + Duration::from_millis(200)
                        }
                        Err(e) => return Err(e.into()),
                    }
                }
                wait().await;
            };

            let mut channel = Channel::new(stream)?;
            let hello = postcard::to_allocvec(&(self.local, &self.roster))?;
            send_setup(&mut channel, &hello, &wait).await?;
            self.token = read_setup(&mut channel, &wait)
                .await?
                .as_slice()
                .try_into()?;
            self.channels.insert(self.authority, channel);
        }
        Ok(())
    }

    pub fn send_game(&self, destination: ClientId, bytes: &[u8]) -> Result<()> {
        let mut packet = self.token.to_vec();
        packet.extend_from_slice(bytes);
        match self.socket.send_to(&packet, address(destination)) {
            Ok(_) => Ok(()),
            Err(e) if unavailable(&e) => Ok(()),
            Err(e) => Err(e.into()),
        }
    }

    pub fn poll<I: Input>(&mut self, now: Duration, network: &mut Network<I>) -> Result<()> {
        self.channels.retain(|&id, channel| {
            for _ in 0..32 {
                match channel.read() {
                    Ok(Some(bytes)) => network.receive_reliable(id, &bytes),
                    Ok(None) => break,
                    Err(_) => {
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
                network.receive_datagram(now, ClientId(source.port().into()), &buffer[8..n]);
            }
        }

        Ok(())
    }

    pub fn flush<I: Input>(&mut self, network: &mut Network<I>) -> bool {
        let mut drained = true;
        self.channels.retain(|&id, channel| {
            for _ in 0..32 {
                match channel.flush() {
                    Ok(true) => {
                        let Some(bytes) = network.pop_reliable(id) else {
                            // A kick disables gameplay immediately. Give the
                            // final TCP frame to the socket before closing.
                            return network.network_stats(id).is_some();
                        };
                        channel.queue(&bytes);
                    }
                    Ok(false) => break,
                    Err(_) => {
                        network.connection_lost(id);
                        return false;
                    }
                }
            }
            drained = false;
            true
        });
        drained
    }
}

async fn send_setup(channel: &mut Channel, bytes: &[u8], wait: &impl AsyncFn()) -> io::Result<()> {
    channel.queue(bytes);
    while !channel.flush()? {
        wait().await;
    }
    Ok(())
}

async fn read_setup(channel: &mut Channel, wait: &impl AsyncFn()) -> io::Result<Vec<u8>> {
    loop {
        if let Some(bytes) = channel.read()? {
            return Ok(bytes);
        }
        wait().await;
    }
}

fn address(id: ClientId) -> SocketAddr {
    SocketAddr::from((Ipv4Addr::LOCALHOST, id.0 as u16))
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
