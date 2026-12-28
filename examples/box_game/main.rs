//! Run two or three copies of this game on one machine. Each player controls one box.
//! See examples/README.md for the launch commands.
mod link;

use ggrsx::{
    ClientId, Event, Input, Network, Options, Rollback, SimulationBatch, Tick, TickInputs,
};
use link::Link;
use macroquad::prelude::*;
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    task::{Context, Poll, Waker},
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

fn controls(headless: bool, tick: Tick) -> Controls {
    if headless {
        // Change direction every second and a half to exercise prediction.
        return Controls {
            x: if tick.0 % 180 < 90 { 1 } else { -1 },
            y: 0,
        };
    }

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
        rollback: &mut Rollback<Controls>,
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
            if step.needs_checksum
                && let Some(mismatch) =
                    rollback.submit_checksum(step.snapshot_tick, world.checksum())
            {
                return Err(format!("Replay disagrees at snapshot {}", mismatch.tick).into());
            }
            self.0.insert(step.snapshot_tick, world.clone());
        }

        while self.0.len() > rollback.required_snapshot_count() {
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

async fn finish_frame(headless: bool) {
    if headless {
        // Poll sockets between ticks without spinning or using a window clock.
        std::thread::sleep(Duration::from_millis(4));
    } else {
        next_frame().await;
    }
}

fn playing(network: &mut Network<Controls>) -> Result<bool> {
    while let Some(event) = network.pop_event()? {
        match event {
            Event::Disconnected { client, reason } => {
                eprintln!("Client {} disconnected: {reason:?}", client.0)
            }
            Event::Kicked => {
                eprintln!("The host removed this client");
                return Ok(false);
            }
            Event::SessionEnded => {
                eprintln!("The host ended the game");
                return Ok(false);
            }
            Event::Desync(mismatch) => {
                return Err(format!("Worlds disagree at snapshot {}", mismatch.tick).into());
            }
        }
    }
    Ok(true)
}

async fn play(mut link: Link, headless: bool) -> Result<()> {
    eprintln!("Waiting on port {}", link.local.0);
    link.connect(async || {
        if !headless {
            clear_background(BLACK);
            draw_text("Waiting for the other players...", 16., 32., 26., WHITE);
        }
        finish_frame(headless).await;
    })
    .await?;

    // Start the clock only after all players are ready.
    let options = Options {
        checksum_interval: std::num::NonZeroU32::new(60),
        max_bytes: link::MAX_GAME_BYTES,
        ..Default::default()
    };
    let (mut rollback, mut network) = Rollback::online(
        link.local,
        link.authority,
        link.roster.iter().copied().filter(|&id| id != link.local),
        options,
    )?;
    rollback.set_target_input_delay(3)?;
    let mut timeline = Timeline(BTreeMap::from([(Tick(0), World::initial(&link.roster))]));
    let origin = Instant::now();
    let mut due = origin;
    let mut next_report = Tick(120);

    loop {
        let now = origin.elapsed();
        link.poll(now, &mut network)?;
        network.handle_timeout(now);
        if !playing(&mut network)? {
            break;
        }

        if !headless && is_key_pressed(KeyCode::L) {
            network.leave();
            playing(&mut network)?;
            break;
        }
        if !headless
            && link.local == link.authority
            && is_key_pressed(KeyCode::K)
            && let Some(&guest) = link
                .roster
                .iter()
                .rev()
                .find(|&&id| network.network_stats(id).is_some())
        {
            network.kick(guest)?;
        }
        link.flush(&mut network);
        if !playing(&mut network)? {
            break;
        }

        let tip = rollback.next_tick();
        let tick_due = Instant::now() >= due;
        let batch = if tick_due {
            let ggrsx::Advance { assignments, batch } =
                rollback.advance_tick(network.drain_updates(), || controls(headless, tip))?;
            if let Some(assignments) = assignments {
                network.apply(assignments);
                if !playing(&mut network)? {
                    break;
                }
            }
            batch
        } else {
            None
        };

        // Flush probes and retries on every frame. Send fresh inputs before
        // starting a potentially expensive replay, even on the first stall.
        while let Some(packet) = network.pop_datagram() {
            link.send_game(packet.destination, &packet.bytes)?;
        }

        if tick_due {
            if let Some(batch) = batch {
                timeline.execute(&mut rollback, batch)?;
            }
            if let Some(progress) = rollback.take_progress()? {
                network.apply(progress);
                if !playing(&mut network)? {
                    break;
                }
            }

            // Only a new tick moves the clock forward. After a stall, start
            // from the current time rather than rushing through missed ticks.
            // If we are ahead of the other game, wait a little longer.
            let lead = network.tick_advantage();
            let slowdown = if lead >= 2. { lead / 60. } else { 0. };
            due = if rollback.next_tick() > tip {
                (due + Duration::from_secs_f64((1. + slowdown) / 60.)).max(Instant::now())
            } else {
                Instant::now()
            };
        }

        let confirmed = rollback.confirmed_until();
        if confirmed >= next_report {
            if let Some(world) = timeline.0.get(&next_report) {
                eprintln!("Confirmed {next_report}: {:x}", world.checksum());
            }
            next_report = next_report.checked_add(120)?;
        }

        if !headless {
            let status = if let Some(peer) = link.roster.iter().find(|&&id| {
                network.network_stats(id).is_some_and(|stats| {
                    now.saturating_sub(stats.last_received.unwrap_or_default())
                        >= Duration::from_secs(2)
                })
            }) {
                format!("No gameplay packets from {} for at least 2 seconds", peer.0)
            } else {
                format!(
                    "WASD: move   L: leave   Tick {}   Confirmed {}",
                    rollback.next_tick(),
                    confirmed
                )
            };
            draw(&timeline.0[&rollback.next_tick()], link.local, &status);
        }
        finish_frame(headless).await;
    }

    // No further simulation is needed. Keep yielding while a partial TCP
    // write finishes, but do not hang on a peer that stopped reading.
    let deadline = Instant::now() + Duration::from_secs(2);
    while !link.flush(&mut network) && Instant::now() < deadline {
        link.poll(origin.elapsed(), &mut network)?;
        finish_frame(headless).await;
    }
    Ok(())
}

async fn interactive(link: Link) {
    if let Err(error) = play(link, false).await {
        eprintln!("{error}");
        while !is_key_pressed(KeyCode::Escape) {
            clear_background(BLACK);
            draw_text(error.to_string(), 16., 32., 22., RED);
            draw_text("Press Escape to close", 16., 64., 22., WHITE);
            next_frame().await;
        }
    }
}

fn main() -> Result<()> {
    let mut headless = false;
    let mut roster = Vec::new();
    for arg in std::env::args().skip(1) {
        if arg == "--headless" {
            headless = true;
        } else {
            roster.push(ClientId(arg.parse::<u16>()?.into()));
        }
    }

    let link = Link::bind(roster)?;
    if headless {
        // All headless waits sleep on this thread, so the game runs to
        // completion without a graphics event loop or async executor.
        let mut game = std::pin::pin!(play(link, true));
        return match game.as_mut().poll(&mut Context::from_waker(Waker::noop())) {
            Poll::Ready(result) => result,
            Poll::Pending => Err("Headless game unexpectedly yielded".into()),
        };
    }

    macroquad::Window::new("ggrsx boxes", interactive(link));
    Ok(())
}
