//! Run several copies on one machine. Each player controls one box.
//! See examples/README.md for launch commands.
mod channel;
mod link;
mod world;

use ggrsx::{ClientId, Event, Input, JoinLimits, Network, Options, Rollback, Route, Tick};
use link::Link;
use macroquad::prelude::*;
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    task::{Context, Poll, Waker},
    time::{Duration, Instant},
};
use world::{Timeline, World};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

const CLIENTS: usize = 8;

const DELAY: u8 = 3;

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

struct Game {
    rollback: Rollback<Controls>,
    timeline: Timeline,
    due: Instant,
    stalled: bool,
    // Start each silence warning's clock when this peer enters play.
    watching: BTreeMap<ClientId, Duration>,
}

impl Game {
    fn new(mut rollback: Rollback<Controls>, world: World) -> Result<Self> {
        rollback.set_target_input_delay(DELAY.into())?;
        Ok(Self {
            timeline: Timeline::new(rollback.next_tick(), world),
            rollback,
            due: Instant::now(),
            stalled: false,
            watching: BTreeMap::new(),
        })
    }

    fn advance(
        &mut self,
        network: &mut Network<Controls>,
        link: &Link,
        headless: bool,
    ) -> Result<bool> {
        // Poll sockets and render between bursts, even with a long backlog.
        for _ in 0..16 {
            let replay = self.rollback.catching_up();
            if !replay && Instant::now() < self.due {
                break;
            }
            let tip = self.rollback.next_tick();
            let advance = self
                .rollback
                .advance_tick(network.drain_updates(), || controls(headless, tip))?;
            if let Some(assignments) = advance.assignments {
                network.apply(assignments);
                if !playing(network)? {
                    return Ok(false);
                }
                // Send fresh inputs before a potentially expensive correction,
                // even when no new tick can run.
                link.send_game(network)?;
            }

            if let Some(batch) = advance.batch {
                self.timeline.execute(&mut self.rollback, batch)?;
            }
            if let Some(progress) = self.rollback.take_progress()? {
                network.apply(progress);
                if !playing(network)? {
                    return Ok(false);
                }
            }
            self.timeline.confirm(&self.rollback);

            if replay && !self.rollback.catching_up() {
                eprintln!("Playing from {}", self.rollback.local_start().unwrap());
                // Start the local clock at participation. Time spent downloading
                // and replaying never becomes a backlog of local controls.
                self.due = Instant::now();
                break;
            }
            if self.rollback.next_tick() == tip {
                if !replay && !self.stalled {
                    eprintln!("Stalled at {tip}");
                    self.stalled = true;
                }
                self.due = Instant::now();
                break;
            }
            if !replay {
                self.stalled = false;
                let lead = network.tick_advantage();
                let slowdown = if lead >= 2. { lead / 60. } else { 0. };
                self.due =
                    (self.due + Duration::from_secs_f64((1. + slowdown) / 60.)).max(Instant::now());
                break;
            }
        }
        Ok(true)
    }

    fn draw(&mut self, local: ClientId, network: &Network<Controls>, now: Duration) {
        if self.rollback.catching_up() {
            waiting(&format!(
                "Catching up at tick {}...",
                self.rollback.next_tick()
            ));
            return;
        }

        self.watching
            .retain(|&id, _| matches!(network.route(id), Some(Route::Playing | Route::Committed)));
        let mut silent = None;
        for (id, route) in network.routes() {
            if route != Route::Preparing {
                let since = *self.watching.entry(id).or_insert(now);
                let contact = network
                    .network_stats(id)
                    .and_then(|stats| stats.last_received)
                    .unwrap_or(since);
                if now.saturating_sub(contact) >= Duration::from_secs(2) {
                    silent = Some(id);
                }
            }
        }

        clear_background(BLACK);
        for (&id, &(x, y)) in &self.timeline.current().0 {
            if id != local {
                draw_rectangle(x as f32, y as f32, 24., 24., BLUE);
            }
        }
        // Keep the local player visible when two boxes overlap.
        if let Some(&(x, y)) = self.timeline.current().0.get(&local) {
            draw_rectangle(x as f32, y as f32, 24., 24., GREEN);
        }
        let status = if let Some(peer) = silent {
            format!("No contact with {} for at least 2 seconds", peer.0)
        } else {
            format!(
                "WASD: move   L: leave   Tick {}   Confirmed {}",
                self.rollback.next_tick(),
                self.rollback.confirmed_until()
            )
        };
        draw_text(&status, 16., 28., 22., WHITE);
    }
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
            Event::Cancelled => return Err("The host cancelled this join".into()),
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

fn waiting(status: &str) {
    clear_background(BLACK);
    draw_text(status, 16., 32., 26., WHITE);
}

async fn play(mut link: Link, headless: bool) -> Result<()> {
    eprintln!(
        "Waiting on port {} for host {}",
        link.local.0, link.authority.0
    );
    link.connect(async || {
        if !headless {
            waiting("Connecting to the other players...");
        }
        finish_frame(headless).await;
    })
    .await?;

    let options = Options {
        checksum_interval: std::num::NonZeroU32::new(60),
        max_bytes: link::MAX_GAME_BYTES,
        joining: Some(JoinLimits {
            clients: CLIENTS,
            ticks: 3600,
            bytes: 8 * 1024 * 1024,
        }),
        ..Default::default()
    };
    let (mut game, mut network) = if link.initial.is_empty() {
        eprintln!("Connected, waiting for snapshot");
        (None, Network::join(link.local, link.authority, options)?)
    } else {
        let (rollback, network) = Rollback::online(
            link.local,
            link.authority,
            link.initial.iter().copied().filter(|&id| id != link.local),
            options,
        )?;
        (
            Some(Game::new(rollback, World::initial(&link.initial))?),
            network,
        )
    };
    let origin = Instant::now();

    loop {
        let now = origin.elapsed();
        link.poll(now, &mut network, game.is_none())?;
        network.handle_timeout(now);
        if !playing(&mut network)? {
            break;
        }

        if !headless && is_key_pressed(KeyCode::L) {
            network.leave();
            playing(&mut network)?;
            break;
        }
        if link.local == link.authority
            && let Some(host) = &game
        {
            link.admit(&mut network, &host.timeline)?;
            if !headless && is_key_pressed(KeyCode::K) {
                let guest = network
                    .routes()
                    .filter(|(_, route)| *route != Route::Preparing)
                    .map(|(id, _)| id)
                    .max();
                if let Some(id) = guest {
                    network.kick(id)?;
                }
            }
        }
        link.flush(&mut network);
        if !playing(&mut network)? {
            break;
        }
        link.send_game(&mut network)?;

        // The world and ggrsx's decoder state can arrive in either order.
        if let Some(tick) = network.snapshot_tick()
            && let Some(bytes) = link.snapshot.take()
        {
            let world = World::decode(&bytes, tick, link.authority)?;
            eprintln!("Restored {tick}: {:x}; catching up", world.checksum());
            let rollback = network.start_replay(tick).ok_or("Cannot start replay")?;
            game = Some(Game::new(rollback, world)?);
        }
        if let Some(game) = &mut game {
            if !game.advance(&mut network, &link, headless)? {
                break;
            }
            if !headless {
                game.draw(link.local, &network, now);
            }
        } else if !headless {
            waiting("Connected. Downloading world...");
        }
        finish_frame(headless).await;
    }

    // No further simulation is needed. Keep yielding while a partial TCP
    // write finishes, but do not hang on a peer that stopped reading.
    let deadline = Instant::now() + Duration::from_secs(2);
    while !link.flush(&mut network) && Instant::now() < deadline {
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
    let mut join = false;
    let mut ports = Vec::new();
    let mut shortcuts = Vec::new();
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--headless" => headless = true,
            "--join" if !join => join = true,
            "--direct" => {
                let port = args.next().ok_or("Expected a guest port after --direct")?;
                shortcuts.push(ClientId(port.parse::<u16>()?.into()));
            }
            _ => ports.push(ClientId(arg.parse::<u16>()?.into())),
        }
    }

    let link = Link::bind(ports, join, shortcuts)?;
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
