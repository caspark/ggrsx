use super::scenario::{IDS, LEAVE_AFTER, Scenario, choice};
use ggrsx::{ClientInput, Input, MembershipChange, TickInputs};
use serde::{Deserialize, Serialize};

#[derive(Debug, Default, Clone, PartialEq, Serialize, Deserialize)]
pub struct Controls {
    pub number: u32,
    pub held: bool,
    pub shot: Option<u32>,
}

impl Input for Controls {
    fn predict(&self) -> Self {
        Self {
            held: self.held,
            ..Self::default()
        }
    }

    fn pad(&self) -> Self {
        self.predict()
    }

    fn can_skip(&self, previous: &Self) -> bool {
        self.number == 0 && self.shot.is_none() && self.held == previous.held
    }
}

pub struct Sample {
    pub target: u32,
    pub controls: Controls,
    pub assigned_until: u32,
}

/// The reference game runs without packets or predictions. Its only inputs
/// are the controls the players chose and when they asked to change delay.
pub struct Script {
    pub samples: Vec<Sample>,
    pub inputs: Vec<Controls>,
}

impl Script {
    pub fn new(scenario: &Scenario, client: usize, count: u32) -> Self {
        let mut inputs = Vec::new();
        let mut samples = Vec::new();
        let mut target = scenario.players[client].delay;
        for n in 0..count {
            let controls = if scenario.changing() {
                if n != 0 && n % 7 == 0 {
                    target = scenario.changes
                        [(client + n as usize / 7 - 1) % scenario.changes.len()]
                        as u32;
                }
                let buttons = choice(scenario.seed ^ IDS[client].0, n.into());
                Controls {
                    number: 0,
                    held: buttons & 1 != 0,
                    shot: (buttons & 6 == 0).then_some(n),
                }
            } else {
                Controls {
                    number: n + 1,
                    ..Controls::default()
                }
            };

            // A sample can move earlier only by giving up its place entirely.
            // Never lose a change of direction or a single press of fire.
            let desired = (n + target) as usize;
            let held = inputs.last().is_some_and(|last: &Controls| last.held);
            let redundant =
                controls.held == held && controls.shot.is_none() && controls.number == 0;
            if desired >= inputs.len() || !redundant {
                while inputs.len() < desired {
                    inputs.push(Controls {
                        held,
                        ..Controls::default()
                    });
                }
                inputs.push(controls.clone());
            }
            samples.push(Sample {
                target,
                controls,
                assigned_until: inputs.len() as u32,
            });
        }
        Self { samples, inputs }
    }
}

#[derive(Clone, Copy, Default, Debug, PartialEq)]
pub struct World {
    pub checksum: u128,
    pub shots: u32,
}

impl World {
    pub fn play(mut self, inputs: &TickInputs<Controls>) -> Self {
        let mut value = 0u128;
        for player in &inputs.clients {
            let input = &player.input;
            value = value * 1000
                + u128::from(input.number)
                + u128::from(input.held) * 2
                + u128::from(input.shot.is_some());
            self.shots += u32::from(input.shot.is_some());
        }
        self.checksum = self.checksum.wrapping_mul(31).wrapping_add(value);
        self
    }
}

pub struct Reference {
    pub scripts: Vec<Script>,
    pub inputs: Vec<TickInputs<Controls>>,
    pub states: Vec<World>,
    /// Commands keep the sample number that created them, even after delay.
    pub shots: Vec<(u64, u32)>,
}

impl Reference {
    pub fn new(scenario: &Scenario, count: u32) -> Self {
        let scripts: Vec<_> = (0..scenario.players.len())
            .map(|i| Script::new(scenario, i, count))
            .collect();
        let departure = scenario
            .departure
            .then(|| scripts[2].samples[LEAVE_AFTER as usize - 1].assigned_until);
        let mut states = vec![World::default()];
        let mut inputs = Vec::new();
        let mut expected = World::default();
        let mut shots = Vec::new();
        for n in 0..count {
            let mut tick = TickInputs {
                clients: Vec::new(),
                membership_changes: Vec::new(),
            };
            for i in [1, 0, 2].into_iter().take(scripts.len()) {
                if i == 2 && departure.is_some_and(|end| n >= end) {
                    if departure == Some(n) {
                        tick.membership_changes.push(MembershipChange::Left(IDS[i]));
                    }
                    continue;
                }
                if let Some(shot) = scripts[i].inputs[n as usize].shot {
                    shots.push((IDS[i].0, shot));
                }
                tick.clients.push(ClientInput {
                    client: IDS[i],
                    input: scripts[i].inputs[n as usize].clone(),
                });
            }

            let value = if scenario.changing() {
                let mut total = 0;
                for (weight, entry) in [1, 1000, 1_000_000]
                    .into_iter()
                    .zip(tick.clients.iter().rev())
                {
                    total += weight
                        * match (entry.input.held, entry.input.shot) {
                            (false, None) => 0,
                            (false, Some(_)) => 1,
                            (true, None) => 2,
                            (true, Some(_)) => 3,
                        };
                    if entry.input.shot.is_some() {
                        expected.shots += 1;
                    }
                }
                total
            } else {
                // The two players count from one after their initial delays.
                // Calculate their result directly, without consulting the script.
                1000 * u128::from((n + 1).saturating_sub(scenario.players[1].delay))
                    + u128::from((n + 1).saturating_sub(scenario.players[0].delay))
            };
            expected.checksum = expected.checksum.wrapping_mul(31).wrapping_add(value);
            inputs.push(tick);
            states.push(expected);
        }
        Self {
            scripts,
            inputs,
            states,
            shots,
        }
    }
}
