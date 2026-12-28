//! Ordered membership traffic. Every removal has its own sealed decoder,
//! so closing another link never requires repeating a transfer.

use crate::{
    ClientId, Departure, Input, NetworkUpdate, SessionFailure, Tick,
    wire::{HISTORY, Receiver},
};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, VecDeque},
    sync::Arc,
};

#[derive(Debug, Serialize, Deserialize)]
pub(crate) enum Message {
    Stop(ClientId, Tick, Departure),
    Data(ClientId, Tick),
    Report(ClientId, Tick),
    Commit(ClientId, Tick),
    Checksum(Tick, u128),
    Leave,
    Kicked,
    End,
}

impl Message {
    pub fn bytes(&self) -> Vec<u8> {
        postcard::to_allocvec(self).expect("control fields are integers and simple enums")
    }
}

struct Outgoing {
    message: Message,
    record: Option<Arc<[u8]>>,
}

enum Upload {
    Queued,
    Receiving(Tick),
    Reported(Tick),
}

struct Removal {
    /// What the authority had when it sent Stop. An upload can advance the
    /// decoder, but the next guest still starts at this original boundary.
    initial: Tick,
    rx: Receiver,
    uploads: BTreeMap<ClientId, Upload>,
}

struct Download {
    rx: Receiver,
    initial: Tick,
    limit: Tick,
    reported: bool,
}

#[derive(Default)]
pub(crate) struct Control {
    queues: BTreeMap<ClientId, VecDeque<Outgoing>>,
    /// Only the authority collects uploads.
    removals: BTreeMap<ClientId, Removal>,
    /// Guests keep the decoding basis for each sealed stream until commit.
    downloads: BTreeMap<ClientId, Download>,
}

impl Control {
    fn send(&mut self, id: ClientId, message: Message) {
        self.queues.entry(id).or_default().push_back(Outgoing {
            message,
            record: None,
        });
    }

    pub fn discard(&mut self, id: ClientId) {
        self.queues.remove(&id);
    }

    pub fn terminal(&mut self, id: ClientId, message: Message) {
        self.discard(id);
        self.send(id, message);
    }

    pub fn pop(&mut self, id: ClientId) -> Option<Vec<u8>> {
        let item = self.queues.get_mut(&id)?.pop_front()?;
        match item.message {
            Message::Stop(source, initial, _) => {
                let removal = self.removals.get_mut(&source)?;
                removal.uploads.insert(id, Upload::Receiving(initial));
            }
            Message::Report(source, _) => self.downloads.get_mut(&source)?.reported = true,
            _ => {}
        }

        let mut bytes = item.message.bytes();
        if let Some(record) = item.record {
            bytes.extend_from_slice(&record);
        }
        Some(bytes)
    }

    // At most HISTORY records per source per link in each direction. Links
    // can drain at different speeds without copying the compressed history.
    fn transfer(
        &mut self,
        id: ClientId,
        source: ClientId,
        start: Tick,
        rx: &Receiver,
    ) -> Result<(), SessionFailure> {
        let queue = self.queues.entry(id).or_default();
        for tick in start.ticks_until(rx.until) {
            let record = rx
                .recent
                .get(&tick)
                .ok_or(SessionFailure::InconsistentRecovery)?;
            queue.push_back(Outgoing {
                message: Message::Data(source, tick),
                record: Some(Arc::clone(record)),
            });
        }
        Ok(())
    }

    pub fn remove<I>(
        &mut self,
        source: ClientId,
        rx: Receiver,
        reason: Departure,
        survivors: impl Iterator<Item = ClientId>,
        updates: &mut Vec<NetworkUpdate<I>>,
    ) -> Result<(), SessionFailure> {
        self.discard(source);
        if reason == Departure::Kicked {
            self.send(source, Message::Kicked);
        }

        // An interrupted upload still counts up to its last valid record.
        for removal in self.removals.values_mut() {
            removal.uploads.remove(&source);
        }

        let mut uploads = BTreeMap::new();
        for id in survivors {
            self.send(id, Message::Stop(source, rx.until, reason));
            uploads.insert(id, Upload::Queued);
        }
        self.removals.insert(
            source,
            Removal {
                initial: rx.until,
                rx,
                uploads,
            },
        );
        self.commit_ready(updates)
    }

    pub fn upload<I: Input>(
        &mut self,
        id: ClientId,
        source: ClientId,
        tick: Tick,
        record: &[u8],
        updates: &mut Vec<NetworkUpdate<I>>,
    ) -> Option<()> {
        let removal = self.removals.get_mut(&source)?;
        let Upload::Receiving(cursor) = removal.uploads.get_mut(&id)? else {
            return None;
        };
        if *cursor != tick || tick - removal.initial >= i64::from(HISTORY) {
            return None;
        }

        if tick < removal.rx.until {
            // Another guest already supplied this delta. Check the whole frame
            // against the accepted bytes without decoding from an old basis.
            if removal.rx.recent.get(&tick)?.as_ref() != record {
                return None;
            }
        } else {
            let value = removal.rx.repair(tick, record)?;
            updates.push(NetworkUpdate::Inputs {
                client: source,
                start: tick,
                values: vec![value],
            });
        }
        *cursor = tick.checked_add(1).ok()?;
        Some(())
    }

    pub fn report(&mut self, id: ClientId, source: ClientId, until: Tick) -> Option<()> {
        let removal = self.removals.get_mut(&source)?;
        let upload = removal.uploads.get_mut(&id)?;
        let Upload::Receiving(cursor) = upload else {
            return None;
        };
        if *cursor != until.max(removal.initial) || removal.initial - until > i64::from(HISTORY) {
            return None;
        }

        *upload = Upload::Reported(until);
        Some(())
    }

    pub fn commit_ready<I>(
        &mut self,
        updates: &mut Vec<NetworkUpdate<I>>,
    ) -> Result<(), SessionFailure> {
        while let Some((&source, _)) = self.removals.iter().find(|(_, removal)| {
            removal
                .uploads
                .values()
                .all(|state| matches!(state, Upload::Reported(_)))
        }) {
            // Move the decision out of the mutable set before queuing downloads.
            // A later loss affects only the queues for that particular link.
            let removal = self.removals.remove(&source).unwrap();
            let end = removal.rx.until;
            for (id, report) in removal.uploads {
                let Upload::Reported(until) = report else {
                    unreachable!()
                };
                if end - until > i64::from(HISTORY) {
                    return Err(SessionFailure::InconsistentRecovery);
                }
                self.transfer(id, source, until, &removal.rx)?;
                self.send(id, Message::Commit(source, end));
            }
            updates.push(NetworkUpdate::Left {
                client: source,
                end,
            });
        }
        Ok(())
    }

    pub fn stop(
        &mut self,
        authority: ClientId,
        source: ClientId,
        initial: Tick,
        mut rx: Receiver,
    ) -> Result<(), SessionFailure> {
        self.transfer(authority, source, initial, &rx)?;
        self.send(authority, Message::Report(source, rx.until));
        let limit = rx.until.min(initial).window_end(HISTORY);
        rx.recent.clear();
        self.downloads.insert(
            source,
            Download {
                rx,
                initial,
                limit,
                reported: false,
            },
        );
        Ok(())
    }

    pub fn download<I: Input>(&mut self, source: ClientId, tick: Tick, record: &[u8]) -> Option<I> {
        let download = self.downloads.get_mut(&source)?;
        if !download.reported || tick >= download.limit {
            return None;
        }
        let value = download.rx.repair(tick, record)?;
        // This guest has already supplied its report. Only the authority
        // needs to forward records it receives during repair.
        download.rx.recent.clear();
        Some(value)
    }

    pub fn commit(&mut self, source: ClientId, end: Tick) -> Option<()> {
        let download = self.downloads.get(&source)?;
        if !download.reported || end < download.initial || end != download.rx.until {
            return None;
        }

        self.downloads.remove(&source);
        Some(())
    }
}
