//! One ordered TCP stream. Each frame has a kind and a two-byte length,
//! leaving the full 65,535 bytes available to a ggrsx control message.
use std::{
    io::{self, Read, Write},
    net::TcpStream,
    time::Instant,
};

pub const INITIAL: u8 = 0;

pub const JOIN: u8 = 1;

pub const TOKEN: u8 = 2;

pub const CONTROL: u8 = 3;

pub const WORLD: u8 = 4;

// With up to 32 boxes, Postcard needs at most 26 bytes for version, tick,
// checksum and count, plus seven per box (three for a port, two per axis).
pub const MAX_WORLD: usize = 256;

/// A socket and all unfinished work for this particular connection.
pub struct Channel {
    stream: TcpStream,
    incoming: Vec<u8>,
    outgoing: Vec<u8>,
    written: usize,
    pub opened: Instant,
    pub closing: Option<Instant>,
    pub snapshot: Option<Vec<u8>>,
}

impl Channel {
    pub fn new(stream: TcpStream) -> io::Result<Self> {
        stream.set_nonblocking(true)?;
        stream.set_nodelay(true)?;
        Ok(Self {
            stream,
            incoming: Vec::new(),
            outgoing: Vec::new(),
            written: 0,
            opened: Instant::now(),
            closing: None,
            snapshot: None,
        })
    }

    // Charge each read, even when a peer dribbles one byte at a time.
    // Never read into the next frame: setup hands this socket to the game.
    pub fn read(&mut self, budget: &mut usize) -> io::Result<Option<(u8, Vec<u8>)>> {
        loop {
            let needed = if self.incoming.len() < 3 {
                3
            } else {
                let len = u16::from_be_bytes([self.incoming[1], self.incoming[2]]) as usize;
                if self.incoming[0] != CONTROL && len > MAX_WORLD {
                    return Err(io::ErrorKind::InvalidData.into());
                }
                3 + len
            };
            if self.incoming.len() == needed {
                let frame = (self.incoming[0], self.incoming[3..].to_vec());
                self.incoming.clear();
                return Ok(Some(frame));
            }

            if *budget == 0 {
                return Ok(None);
            }
            *budget -= 1;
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

    pub fn queue(&mut self, kind: u8, bytes: &[u8]) {
        debug_assert!(self.outgoing.is_empty());
        let len = u16::try_from(bytes.len()).expect("session messages fit a two-byte length");
        self.outgoing.push(kind);
        self.outgoing.extend_from_slice(&len.to_be_bytes());
        self.outgoing.extend_from_slice(bytes);
    }

    pub fn flush(&mut self, budget: &mut usize) -> io::Result<bool> {
        while self.written < self.outgoing.len() {
            if *budget == 0 {
                return Ok(false);
            }
            *budget -= 1;
            let end = self.outgoing.len().min(self.written + 4096);
            match self.stream.write(&self.outgoing[self.written..end]) {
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
