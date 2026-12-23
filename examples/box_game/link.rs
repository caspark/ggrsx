//! This application knows the peer's loopback address. A new pair of launch
//! tokens keeps delayed datagrams from a previous game out of this session.
use ggrsx::ClientId;
use serde::{Deserialize, Serialize};
use std::{
    io,
    net::{Ipv4Addr, SocketAddr, UdpSocket},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use super::Result;

// Reserve one byte for the message type and up to ten bytes for each of
// the two launch tokens that Postcard writes before the game packet.
pub const MAX_GAME_BYTES: usize = 65_507 - 21;

#[derive(Serialize, Deserialize)]
enum Envelope {
    Hello(u64),
    Ready { sender: u64, echo: u64 },
    Game { sender: u64, receiver: u64 },
}

// Some UDP stacks report an ICMP port-unreachable response on the next
// socket operation. The other window may not have started yet, or it may
// have closed. Retries and the session timeout handle both as packet loss.
fn peer_unreachable(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::ConnectionReset | io::ErrorKind::ConnectionRefused
    )
}

/// The two windows use their port numbers as client IDs. The IDs can repeat
/// across games, so every packet also identifies the two launches.
pub struct Link {
    socket: UdpSocket,
    address: SocketAddr,
    token: u64,
    /// We learn the other game's token only when it echoes ours. Until then
    /// we ignore gameplay packets and keep asking if the other game is ready.
    peer: Option<u64>,
    retry: Instant,
    pub local: ClientId,
    pub remote: ClientId,
}

impl Link {
    pub fn bind() -> Result<Self> {
        let args: Vec<_> = std::env::args().skip(1).collect();
        let [local, remote] = &args[..] else {
            return Err("Usage: box_game LOCAL_PORT PEER_PORT".into());
        };
        let local: u16 = local.parse()?;
        let remote: u16 = remote.parse()?;
        if local == remote || local == 0 || remote == 0 {
            return Err("Choose two different nonzero ports".into());
        }

        let socket = UdpSocket::bind((Ipv4Addr::LOCALHOST, local))?;
        socket.set_nonblocking(true)?;

        // A new launch time distinguishes this game from an earlier one on
        // the same port. It cannot prove who sent a packet.
        let token = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos() as u64;
        Ok(Self {
            socket,
            address: SocketAddr::from((Ipv4Addr::LOCALHOST, remote)),
            token,
            peer: None,
            retry: Instant::now(),
            local: ClientId(local.into()),
            remote: ClientId(remote.into()),
        })
    }

    fn send(&self, header: Envelope, payload: &[u8]) -> Result<()> {
        let mut bytes = postcard::to_allocvec(&header)?;
        bytes.extend_from_slice(payload);

        // Startup messages and gameplay both tolerate packet loss. Never block
        // rendering to wait for buffer space.
        match self.socket.send_to(&bytes, self.address) {
            Ok(_) => Ok(()),
            Err(e) if e.kind() == io::ErrorKind::WouldBlock || peer_unreachable(&e) => Ok(()),
            Err(e) => Err(e.into()),
        }
    }

    pub fn send_game(&self, bytes: &[u8]) -> Result<()> {
        let receiver = self.peer.ok_or("Peer is not ready")?;
        self.send(
            Envelope::Game {
                sender: self.token,
                receiver,
            },
            bytes,
        )
    }

    pub fn poll(&mut self, mut deliver: impl FnMut(ClientId, &[u8])) -> Result<bool> {
        if self.peer.is_none() && Instant::now() >= self.retry {
            self.send(Envelope::Hello(self.token), &[])?;
            self.retry = Instant::now() + Duration::from_millis(200);
        }

        // Return to rendering even if unrelated packets keep arriving.
        let mut buffer = [0; 65_536];
        for _ in 0..256 {
            let (n, source) = match self.socket.recv_from(&mut buffer) {
                Ok(packet) => packet,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                Err(e) if peer_unreachable(&e) => continue,
                Err(e) => return Err(e.into()),
            };
            if source != self.address {
                continue;
            }

            let Ok((header, payload)) = postcard::take_from_bytes(&buffer[..n]) else {
                continue;
            };
            match header {
                // The other game may have missed our reply. Keep answering
                // its requests even after we have started playing.
                Envelope::Hello(token)
                    if payload.is_empty() && self.peer.is_none_or(|p| p == token) =>
                {
                    self.send(
                        Envelope::Ready {
                            sender: self.token,
                            echo: token,
                        },
                        &[],
                    )?;
                }
                Envelope::Ready { sender, echo }
                    if payload.is_empty() && echo == self.token && self.peer.is_none() =>
                {
                    self.peer = Some(sender);
                }
                Envelope::Game { sender, receiver }
                    if self.peer == Some(sender) && receiver == self.token =>
                {
                    deliver(self.remote, payload);
                }
                _ => (),
            }
        }
        Ok(self.peer.is_some())
    }
}
