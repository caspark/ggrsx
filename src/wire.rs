//! Datagram framing and predecessor-relative records. No application or transport types here.
use super::*;

pub const WINDOW: u32 = 128;
pub const MAX_DECODED: usize = 8 * 1024 * 1024;
// One tag, two u32 cursors and one u32 record length (five bytes per Postcard varint).
pub const HEADER_LIMIT: usize = 16;

#[derive(Serialize, Deserialize)]
pub enum Header {
    Inputs {
        start: u32,
        ack: u32,
    },
    Ack(u32),
    Checksum {
        tick: u32,
        value: u128,
    },
    Departure {
        client: ClientId,
        until: u32,
    },
    Ping {
        sent: Duration,
        tick: u32,
    },
    Pong {
        sent: Duration,
        tick: u32,
        remote: u32,
    },
}
impl Header {
    pub fn bytes(&self) -> Vec<u8> {
        postcard::to_allocvec(self).expect("only integer fields in header")
    }
}

pub fn encode(_: &[u8], input: &[u8]) -> Vec<u8> {
    input.to_vec()
}
fn decode(_: &[u8], data: &[u8], limit: usize) -> Option<Vec<u8>> {
    (data.len() <= limit).then(|| data.to_vec())
}
pub struct Record {
    bytes: Vec<u8>,
    decoded_len: usize,
}
impl Record {
    pub fn new(base: &[u8], input: &[u8], max: usize) -> Result<Self, Error> {
        if input.len() > MAX_DECODED {
            return Err(Error::InputTooLarge);
        }
        let encoded = encode(base, input);
        if encoded.len() + HEADER_LIMIT > max {
            return Err(Error::InputTooLarge);
        }
        let mut bytes = postcard::to_allocvec(&(encoded.len() as u32)).unwrap();
        bytes.extend_from_slice(&encoded);
        Ok(Self {
            bytes,
            decoded_len: input.len(),
        })
    }
}

/// One copy of the stream, regardless of the recipient count. The map is contiguous.
#[derive(Default)]
pub struct Output {
    pub records: BTreeMap<u32, Record>,
    pub base: Vec<u8>,
    pub until: u32,
}
impl Output {
    pub fn packets(&self, from: u32, ack: u32, target: usize, mut send: impl FnMut(Vec<u8>)) {
        let mut packet = Vec::new();
        let mut expanded = 0;
        for (&start, record) in self.records.range(from..) {
            if !packet.is_empty()
                && (packet.len() + record.bytes.len() > target
                    || expanded + record.decoded_len > MAX_DECODED)
            {
                send(std::mem::take(&mut packet));
                expanded = 0;
            }
            if packet.is_empty() {
                packet = Header::Inputs { start, ack }.bytes();
            }
            packet.extend_from_slice(&record.bytes);
            expanded += record.decoded_len;
        }
        if !packet.is_empty() {
            send(packet);
        }
    }
}

#[derive(Default)]
pub struct Receiver {
    pub until: u32,
    base: Vec<u8>,
}
impl Receiver {
    /// Decode a packet into temporary storage. A malformed suffix must not accept
    /// a partial prefix, advance the reference or acknowledge our outgoing stream.
    pub fn accept<I: Input>(
        &mut self,
        start: u32,
        mut data: &[u8],
        max_until: u32,
    ) -> Option<Vec<(u32, I)>> {
        let mut records = Vec::new();
        let mut end = start;
        while !data.is_empty() {
            if records.len() >= WINDOW as usize {
                return None;
            }
            let (len, rest) = postcard::take_from_bytes::<u32>(data).ok()?;
            let (encoded, rest) = rest.split_at_checked(len as usize)?;
            records.push((end, encoded));
            end = end.checked_add(1)?;
            data = rest;
        }
        if records.is_empty() || end > max_until || end.saturating_sub(self.until) > WINDOW {
            return None;
        }
        if start > self.until {
            return None;
        }
        let mut remaining = MAX_DECODED;
        let mut accepted = Vec::new();
        let mut last = None;
        for (tick, encoded) in records {
            if tick < self.until {
                continue;
            }
            let bytes = decode(last.as_deref().unwrap_or(&self.base), encoded, remaining)?;
            remaining -= bytes.len();
            let (value, []) = postcard::take_from_bytes::<I>(&bytes).ok()? else {
                return None;
            };
            accepted.push((tick, value));
            last = Some(bytes);
        }
        if let Some(bytes) = last {
            self.base = bytes;
            self.until = end;
        }
        Some(accepted)
    }
}
