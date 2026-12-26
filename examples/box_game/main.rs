//! Run two or three copies of this game on one machine. Each player controls one box.
//! See examples/README.md for the launch commands.
mod link;

use ggrsx::{ClientId, Event, Input, Options, Session, SimulationBatch, Tick, TickInputs};
use link::Link;
use macroquad::prelude::*;
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    time::{Duration, Instant},
};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

#[derive(Default, Clone, PartialEq, Serialize, Deserialize)]
struct Controls {
    x: i8,
    y: i8,
}

impl Input for Controls {
    fn predict(&self) -> Self {
        self.clone()
    }

    fn pad(&self) -> Self {
        self.clone()
    }

    fn can_skip(&self, previous: &Self) -> bool {
        self == previous
    }
}

fn controls() -> Controls {
    Controls {
        x: is_key_down(KeyCode::D) as i8 - is_key_down(KeyCode::A) as i8,
        y: is_key_down(KeyCode::S) as i8 - is_key_down(KeyCode::W) as i8,
    }
}

// Integer movement and a fixed playfield keep the simulation independent of
// window dimensions, rendering speed and which player owns this process.
#[derive(Clone)]
struct World(BTreeMap<ClientId, (i32, i32)>);

impl World {
    fn initial(roster: &[ClientId]) -> Self {
        Self(
            roster
                .iter()
                .enumerate()
                .map(|(i, &id)| (id, (100 + 200 * i as i32, 100)))
                .collect(),
        )
    }

    fn step(&mut self, inputs: TickInputs<Controls>) {
        for ggrsx::MembershipChange::Left(id) in inputs.membership_changes {
            self.0.remove(&id);
        }

        for entry in inputs.clients {
            let (x, y) = self
                .0
                .get_mut(&entry.client)
                .expect("each active client should have a box");
            *x = (*x + i32::from(entry.input.x.clamp(-1, 1)) * 3).rem_euclid(640);
            *y = (*y + i32::from(entry.input.y.clamp(-1, 1)) * 3).rem_euclid(440);
        }
    }

    fn checksum(&self) -> u128 {
        self.0.iter().fold(0u128, |h, (id, &(x, y))| {
            h.wrapping_mul(31) ^ ((id.0 as u128) << 64) ^ ((x as u128) << 32) ^ y as u128
        })
    }
}

struct Timeline(BTreeMap<Tick, World>);

impl Timeline {
    fn execute(
        &mut self,
        session: &mut Session<Controls>,
        batch: SimulationBatch<Controls>,
    ) -> Result<()> {
        // If input 5 was wrong, start from snapshot 5 and replace snapshots
        // 6 onward. The session may ask again for a checksum we calculated
        // earlier because the correction can change every later result.
        let mut world = self
            .0
            .get(&batch.start)
            .ok_or("Missing rollback snapshot")?
            .clone();

        for step in batch.steps {
            world.step(step.inputs);
            if step.needs_checksum {
                session.submit_checksum(step.snapshot_tick, world.checksum());
            }
            self.0.insert(step.snapshot_tick, world.clone());
        }

        while self.0.len() > session.required_snapshot_count() {
            self.0.pop_first();
        }
        Ok(())
    }
}

fn draw(world: &World, local: ClientId, status: &str) {
    clear_background(BLACK);
    for (&id, &(x, y)) in &world.0 {
        draw_rectangle(
            x as f32,
            y as f32,
            24.,
            24.,
            if id == local { GREEN } else { BLUE },
        );
    }
    draw_text(status, 16., 28., 22., WHITE);
}

async fn waiting() {
    clear_background(BLACK);
    draw_text("Waiting for the other players...", 16., 32., 26., WHITE);
    next_frame().await;
}

async fn play() -> Result<()> {
    let mut link = Link::bind()?;
    eprintln!("Waiting on port {}", link.local.0);
    link.connect().await?;

    // Start the clock only after all players are ready.
    let options = Options {
        checksum_interval: std::num::NonZeroU32::new(60),
        max_bytes: link::MAX_GAME_BYTES,
        ..Default::default()
    };
    let mut session = Session::new(
        link.local,
        link.authority,
        link.roster.iter().copied().filter(|&id| id != link.local),
        options,
    )?;
    session.set_target_input_delay(3)?;
    let mut timeline = Timeline(BTreeMap::from([(Tick(0), World::initial(&link.roster))]));
    let origin = Instant::now();
    let mut due = origin;
    let mut interrupted = BTreeSet::new();
    let mut next_report = Tick(120);
    let mut leaving = false;

    loop {
        let now = origin.elapsed();
        link.poll(now, &mut session)?;
        session.handle_timeout(now);
        if is_key_pressed(KeyCode::L) {
            session.leave();
            leaving = true;
        }
        if link.local == link.authority && is_key_pressed(KeyCode::K) {
            for &guest in link.roster.iter().rev() {
                if session.kick(guest).is_ok() {
                    eprintln!("Scheduled removal of {}", guest.0);
                    break;
                }
            }
        }

        while let Some(event) = session.pop_event()? {
            match event {
                Event::Interrupted { client, .. } => {
                    interrupted.insert((link.local, client));
                }
                Event::Resumed(client) => {
                    interrupted.remove(&(link.local, client));
                }
                Event::LinkChanged {
                    reporter,
                    peer,
                    degraded,
                } => {
                    if degraded {
                        interrupted.insert((reporter, peer));
                    } else {
                        interrupted.remove(&(reporter, peer));
                    }
                }
                Event::Released { client, reason } => {
                    eprintln!("Client {} released: {reason:?}", client.0);
                    if client == link.local {
                        return Ok(());
                    }
                    // On the host the last frame may still be queued. The
                    // released guest closes TCP after reading that frame.
                    interrupted.retain(|&(a, b)| a != client && b != client);
                }
                Event::SessionEnded => {
                    eprintln!("The host ended the game");
                    while !link.flush(&mut session) {
                        link.poll(origin.elapsed(), &mut session)?;
                        next_frame().await;
                    }
                    return Ok(());
                }
                Event::Disconnected(id) => {
                    eprintln!(
                        "Client {} disconnected at local tick {}",
                        id.0,
                        session.next_tick()
                    );
                    link.close(id);
                    interrupted.retain(|&(a, b)| a != id && b != id);
                }
                // This game chooses to stop rather than display divergent worlds.
                Event::Desync { tick, .. } => {
                    return Err(format!("Worlds disagree at tick {tick}").into());
                }
            }
        }

        if Instant::now() >= due {
            let tip = session.next_tick();

            // Timeline::execute submits every requested checksum before returning.
            // If one is missing, retrying here would just repeat the error.
            if let Some(batch) = session.advance_tick(controls)? {
                timeline.execute(&mut session, batch)?;
            }

            // Only a new tick moves the clock forward. After a stall, start
            // from the current time rather than rushing through missed ticks.
            // If we are ahead of the other game, wait a little longer.
            let lead = session.tick_advantage();
            let slowdown = if lead >= 2. { lead / 60. } else { 0. };
            due = if session.next_tick() > tip {
                (due + Duration::from_secs_f64((1. + slowdown) / 60.)).max(Instant::now())
            } else {
                Instant::now()
            };
        }

        link.flush(&mut session);
        while let Some(packet) = session.pop_datagram() {
            link.send_game(packet.destination, &packet.bytes)?;
        }

        let confirmed = session.confirmed_until();
        if confirmed >= next_report {
            if let Some(world) = timeline.0.get(&next_report) {
                eprintln!("Confirmed {next_report}: {:x}", world.checksum());
            }
            next_report = next_report.checked_add(120)?;
        }

        let status = if session.recovering() {
            "Recovering missing inputs...".to_string()
        } else if leaving {
            "Leaving after everyone has your inputs...".to_string()
        } else if let Some((reporter, peer)) = interrupted.first() {
            format!("{} is waiting for inputs from {}", reporter.0, peer.0)
        } else {
            format!(
                "WASD: move   L: leave   Tick {}   Confirmed {}",
                session.next_tick(),
                confirmed
            )
        };
        draw(&timeline.0[&session.next_tick()], link.local, &status);
        next_frame().await;
    }
}

#[macroquad::main("ggrsx boxes")]
async fn main() {
    if let Err(error) = play().await {
        eprintln!("{error}");
        while !is_key_pressed(KeyCode::Escape) {
            clear_background(BLACK);
            draw_text(error.to_string(), 16., 32., 22., RED);
            draw_text("Press Escape to close", 16., 64., 22., WHITE);
            next_frame().await;
        }
    }
}
