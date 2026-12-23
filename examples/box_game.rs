//! Run two copies: `cargo run --example box_game -- 7000 7001` and
//! `cargo run --example box_game -- 7001 7000`. Use WASD to move.
use ggrsx::{ClientId, Input, Session};
use macroquad::prelude::*;
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    net::{SocketAddr, UdpSocket},
    time::{Duration, Instant},
};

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
#[macroquad::main("ggrsx boxes")]
async fn main() {
    let ports: Vec<u16> = std::env::args()
        .skip(1)
        .map(|p| p.parse().unwrap())
        .collect();
    let local = ClientId(ports[0].into());
    let remote = ClientId(ports[1].into());
    let address = SocketAddr::from(([127, 0, 0, 1], ports[1]));
    let socket = UdpSocket::bind((std::net::Ipv4Addr::LOCALHOST, ports[0])).unwrap();
    socket.set_nonblocking(true).unwrap();
    let mut session = Session::<Controls>::new(local, [remote], Default::default()).unwrap();
    session.set_input_delay(3).unwrap();
    let mut world = BTreeMap::new();
    let mut due = Instant::now();
    let interval = Duration::from_secs_f64(1. / 60.);
    let origin = Instant::now();
    loop {
        let mut buf = [0; 65536];
        for _ in 0..256 {
            let (len, from) = match socket.recv_from(&mut buf) {
                Ok(p) => p,
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => break,
                Err(e) => panic!("{e}"),
            };
            if from == address {
                session.receive(origin.elapsed(), remote, &buf[..len]);
            }
        }
        session.handle_timeout(origin.elapsed());
        if Instant::now() >= due {
            if let Some(inputs) = session.advance_tick(controls).unwrap() {
                for v in inputs.clients {
                    let (x, y) = world.entry(v.client).or_insert((
                        if v.client == local.min(remote) {
                            100i32
                        } else {
                            300i32
                        },
                        100i32,
                    ));
                    *x = (*x + i32::from(v.input.x.clamp(-1, 1)) * 3).rem_euclid(640);
                    *y = (*y + i32::from(v.input.y.clamp(-1, 1)) * 3).rem_euclid(440);
                }
                due += interval;
            } else {
                due = Instant::now();
            }
        }
        while let Some(packet) = session.pop_outgoing() {
            socket.send_to(&packet.bytes, address).unwrap();
        }
        while let Some(event) = session.pop_event() {
            println!("{event:?}");
        }
        clear_background(BLACK);
        for (&id, &(x, y)) in &world {
            draw_rectangle(
                x as f32,
                y as f32,
                24.,
                24.,
                if id == local { GREEN } else { BLUE },
            );
        }
        next_frame().await;
    }
}
