//! Rollback snapshots, including the world a new player downloads.
use super::{Controls, Result};
use ggrsx::{ClientId, MembershipChange, Rollback, SimulationBatch, Tick, TickInputs};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

const WORLD_VERSION: u8 = 1;

// Integer movement and a fixed playfield keep the simulation independent of
// window dimensions, rendering speed and which player owns this process.
#[derive(Clone, Serialize, Deserialize)]
pub struct World(pub BTreeMap<ClientId, (i32, i32)>);

impl World {
    pub fn initial(roster: &[ClientId]) -> Self {
        Self(
            roster
                .iter()
                .enumerate()
                .map(|(i, &id)| (id, (100 + 200 * (i % 3) as i32, 100 + 100 * (i / 3) as i32)))
                .collect(),
        )
    }

    fn step(&mut self, inputs: TickInputs<Controls>) -> Result<()> {
        for change in inputs.membership_changes {
            match change {
                MembershipChange::Joined(id) => {
                    // Start afresh even if this port belonged to an earlier player.
                    let x = 40 + (id.0 % 8) as i32 * 76;
                    self.0.insert(id, (x, 360));
                }
                MembershipChange::Left(id) => {
                    self.0.remove(&id);
                }
            }
        }

        for entry in inputs.clients {
            let (x, y) = self
                .0
                .get_mut(&entry.client)
                .ok_or("Missing player in snapshot")?;
            *x = (*x + i32::from(entry.input.x.clamp(-1, 1)) * 3).rem_euclid(640);
            *y = (*y + i32::from(entry.input.y.clamp(-1, 1)) * 3).rem_euclid(440);
        }
        Ok(())
    }

    pub fn checksum(&self) -> u128 {
        self.0.iter().fold(0u128, |h, (id, &(x, y))| {
            h.wrapping_mul(31) ^ ((id.0 as u128) << 64) ^ ((x as u128) << 32) ^ y as u128
        })
    }

    pub fn decode(bytes: &[u8], expected: Tick, host: ClientId) -> Result<Self> {
        let ((version, tick, sum, world), rest) =
            postcard::take_from_bytes::<(u8, Tick, u128, Self)>(bytes)?;
        // The frame limits the payload. A retired player can still have
        // inputs due when its connection slot has already been filled.
        if version != WORLD_VERSION
            || tick != expected
            || !rest.is_empty()
            || sum != world.checksum()
            || !world.0.contains_key(&host)
            || world.0.iter().any(|(id, &(x, y))| {
                !(1..=65535).contains(&id.0) || !(0..640).contains(&x) || !(0..440).contains(&y)
            })
        {
            return Err("Invalid world snapshot".into());
        }
        Ok(world)
    }
}

pub struct Timeline {
    snapshots: BTreeMap<Tick, World>,
    confirmed: Tick,
}

impl Timeline {
    pub fn new(tick: Tick, world: World) -> Self {
        Self {
            snapshots: BTreeMap::from([(tick, world)]),
            confirmed: tick,
        }
    }

    pub fn current(&self) -> &World {
        self.snapshots.last_key_value().unwrap().1
    }

    // The encoded copy stays with its TCP connection even after we evict
    // this world from the ordinary rollback window.
    pub fn pin(&self, tick: Tick) -> Result<Vec<u8>> {
        let world = self
            .snapshots
            .get(&tick)
            .ok_or("Missing confirmed snapshot")?;
        Ok(postcard::to_allocvec(&(
            WORLD_VERSION,
            tick,
            world.checksum(),
            world,
        ))?)
    }

    pub fn execute(
        &mut self,
        rollback: &mut Rollback<Controls>,
        batch: SimulationBatch<Controls>,
    ) -> Result<()> {
        // If input 5 was wrong, start from snapshot 5 and replace snapshots
        // 6 onward. The correction can change every later checksum.
        let mut world = self
            .snapshots
            .get(&batch.start)
            .ok_or("Missing rollback snapshot")?
            .clone();
        for step in batch.steps {
            world.step(step.inputs)?;
            if step.needs_checksum
                && let Some(mismatch) =
                    rollback.submit_checksum(step.snapshot_tick, world.checksum())
            {
                return Err(format!("Replay disagrees at snapshot {}", mismatch.tick).into());
            }
            self.snapshots.insert(step.snapshot_tick, world.clone());
        }
        Ok(())
    }

    pub fn confirm(&mut self, rollback: &Rollback<Controls>) {
        // Announce changes once, after corrections, skipping the whole
        // historical interval even when later batches replay part of it.
        for tick in self.confirmed.ticks_until(rollback.confirmed_until()) {
            let after = Tick(tick.0 + 1);
            let world = &self.snapshots[&after];
            if rollback.local_start().is_some_and(|start| tick >= start) {
                let before = &self.snapshots[&tick];
                for id in before.0.keys().filter(|id| !world.0.contains_key(id)) {
                    eprintln!("Left {} at {tick}", id.0);
                }
                for id in world.0.keys().filter(|id| !before.0.contains_key(id)) {
                    eprintln!("Joined {} at {tick}", id.0);
                }
            }
            if after.0.is_multiple_of(120) {
                eprintln!("Confirmed {after}: {:x}", world.checksum());
            }
        }
        self.confirmed = rollback.confirmed_until();
        while self.snapshots.len() > rollback.required_snapshot_count() {
            self.snapshots.pop_first();
        }
    }
}
