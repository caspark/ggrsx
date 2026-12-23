use ggrsx::{ClientId, Options, SyncTest};
use hegel::{TestCase, generators as gs};
use std::num::{NonZeroU16, NonZeroU32};

// The first machine has the larger ID on purpose. A game that simulates in
// connection order rather than ID order should fail even with two players.
pub const IDS: [ClientId; 3] = [ClientId(71), ClientId(2), ClientId(999)];

/// In departure scenarios the third machine stops after 40 samples. The
/// others can still receive inputs it assigned to later ticks using delay.
pub const LEAVE_AFTER: u32 = 40;

/// Give each link its own stream of choices. Dropping a packet on A → B
/// should not consume the next random choice for B → A. SplitMix64 lets us
/// look up a choice by packet number without recording the whole run.
pub fn choice(seed: u64, index: u64) -> u64 {
    let mut z = seed.wrapping_add((index + 1).wrapping_mul(0x9e3779b97f4a7c15));
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d049bb133111eb);
    z ^ (z >> 31)
}

#[derive(Clone, Copy, Debug)]
pub struct Player {
    pub delay: u32,
    pub prediction: u32,
    pub replay: u16,
    pub verify: bool,
    pub period_ms: u64,
    pub worker_ms: u64,
    pub poll_ms: u64,
}

impl Player {
    pub fn options(self, scenario: &Scenario) -> Options {
        Options {
            max_prediction: self.prediction,
            sync_test: NonZeroU16::new(self.replay).map_or(SyncTest::Disabled, |distance| {
                SyncTest::Replay {
                    distance,
                    verify: self.verify,
                }
            }),
            checksum_interval: NonZeroU32::new(scenario.interval),
            target_bytes: scenario.target,
            max_bytes: scenario.limit,
            ..Options::default()
        }
    }
}

#[derive(Clone, Debug)]
pub struct Scenario {
    pub seed: u64,
    pub players: Vec<Player>,
    pub interval: u32,
    pub departure: bool,
    pub target: usize,
    pub limit: usize,
    pub start_ms: u64,
    pub heal_ms: u64,
    pub loss_percent: u64,
    pub jitter_ms: u64,
    /// Each entry changes the target delay for the next group of samples.
    pub changes: Vec<u8>,
}

impl Scenario {
    pub fn seeded(seed: u64, count: usize) -> Self {
        let players = (0..count)
            .map(|i| {
                let bits = choice(seed, i as u64);
                Player {
                    delay: (bits % 12) as u32,
                    prediction: [0, 1, 4, 8, 16][(bits >> 8) as usize % 5],
                    replay: [0, 0, 1, 3, 8][(bits >> 16) as usize % 5],
                    verify: bits & 128 != 0,
                    period_ms: 14 + (bits >> 24) % 5,
                    worker_ms: (bits >> 32) % 38,
                    poll_ms: 1 + (bits >> 40) % 10,
                }
            })
            .collect();
        let bits = choice(seed, 9);
        Self {
            seed,
            players,
            interval: 4,
            departure: false,
            target: 64,
            limit: 1200,
            start_ms: 500,
            heal_ms: 2400 + bits % 800,
            loss_percent: 5 + (bits >> 8) % 25,
            jitter_ms: 10 + (bits >> 16) % 110,
            changes: (0..8).map(|n| (choice(seed, 20 + n) % 20) as u8).collect(),
        }
    }

    pub fn draw(tc: &TestCase, count: usize) -> Self {
        let mut scenario = Self::seeded(tc.draw_named("seed", gs::integers::<u64>()), count);
        scenario.start_ms = tc.draw_named("warmup ms", gs::integers::<u64>().max_value(650));
        scenario.heal_ms = scenario.start_ms
            + tc.draw_named(
                "fault ms",
                gs::integers::<u64>().min_value(1200).max_value(3200),
            );
        scenario.loss_percent = tc.draw_named("loss %", gs::integers::<u64>().max_value(45));
        scenario.jitter_ms = tc.draw_named("jitter ms", gs::integers::<u64>().max_value(200));
        scenario.interval = tc.draw_named("checksum interval", gs::integers::<u32>().max_value(12));
        scenario.target = tc.draw_named(
            "packet target",
            gs::integers::<usize>().min_value(64).max_value(1200),
        );

        // If everyone buffers dozens of ticks, the game can finish without
        // ever correcting a prediction. Also draw games in which the whole
        // group plays with just a few ticks of delay.
        let short = tc.draw_named("short buffers", gs::booleans());
        let limit = if short { 8 } else { 127 };
        let replay = if short { 3 } else { 12 };
        for p in &mut scenario.players {
            p.delay = tc.draw_named("initial delay", gs::integers::<u32>().max_value(limit));
            p.prediction = tc.draw_named("prediction", gs::integers::<u32>().max_value(limit));
            p.replay = tc.draw_named("replay", gs::integers::<u16>().max_value(replay));
            p.verify = tc.draw_named("verify", gs::booleans());
            p.period_ms =
                tc.draw_named("tick ms", gs::integers::<u64>().min_value(14).max_value(19));
            p.poll_ms = tc.draw_named("poll ms", gs::integers::<u64>().min_value(1).max_value(20));
            p.worker_ms = tc.draw_named("worker ms", gs::integers::<u64>().max_value(45));
        }
        if count == 3 {
            scenario.changes = tc.draw_named(
                "delay changes",
                gs::vecs(gs::integers::<u8>().max_value(limit as u8))
                    .min_size(1)
                    .max_size(16),
            );
        }
        scenario
    }

    pub fn changing(&self) -> bool {
        self.players.len() == 3
    }
}
