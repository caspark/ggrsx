use super::scenario::{IDS, Scenario, choice};
use ggrsx::{ClientId, ClientInput, Input, MembershipChange, TickInputs};
use serde::{Deserialize, Serialize};

#[derive(Debug, Default, Clone, PartialEq, Serialize, Deserialize)]
pub struct Controls {
    pub number: u32,
    #[serde(with = "released")]
    pub held: bool,
    pub shot: Option<u32>,
}

// Encode the released button as one. A neutral input must not look like
// the empty XOR basis at the start of a newly admitted stream.
mod released {
    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S: Serializer>(held: &bool, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_bool(!*held)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(decoder: D) -> Result<bool, D::Error> {
        bool::deserialize(decoder).map(|released| !released)
    }
}

impl Input for Controls {
    fn predict(&self) -> Self {
        // Deliberately non-idempotent: chaining predictions would change
        // this number again on every tick of a gap.
        Self {
            number: self.number + 1,
            held: self.held,
            shot: None,
        }
    }

    fn pad(&self) -> Self {
        Self {
            held: self.held,
            ..Default::default()
        }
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
                    number: [20000, 40000, 0, 60000][client] + 2 * n + 1,
                    shot: Some(n),
                    held: n.is_multiple_of(2),
                }
            };

            samples.push(Sample {
                target,
                controls,
                assigned_until: 0,
            });
        }
        let mut script = Self {
            samples,
            inputs: Vec::new(),
        };
        script.plan();
        script
    }

    pub fn plan(&mut self) {
        self.inputs.clear();
        for (n, sample) in self.samples.iter_mut().enumerate() {
            let controls = &sample.controls;
            // A sample can move earlier only by giving up its place entirely.
            // Never lose a change of direction or a single press of fire.
            let desired = n + sample.target as usize;
            let held = self.inputs.last().is_some_and(|last: &Controls| last.held);
            let redundant =
                controls.held == held && controls.shot.is_none() && controls.number == 0;
            if desired >= self.inputs.len() || !redundant {
                while self.inputs.len() < desired {
                    self.inputs.push(Controls {
                        held,
                        ..Controls::default()
                    });
                }
                self.inputs.push(controls.clone());
            }
            sample.assigned_until = self.inputs.len() as u32;
        }
    }
}

/// Each input before `until` is in the script. A closed stream is complete.
/// `Network`, the application inbox and `Rollback` can each see a different prefix.
#[derive(Clone, Copy, Default, Debug, PartialEq)]
pub struct Stream {
    pub until: u32,
    pub closed: bool,
}

pub type View = [Stream; 4];

pub fn known(view: &View, count: usize) -> u32 {
    view[..count]
        .iter()
        .filter(|s| !s.closed)
        .map(|s| s.until)
        .min()
        .unwrap()
}

pub struct Reference {
    pub scripts: Vec<Script>,
    /// Only the authority's irrevocable decisions enter the reference game.
    pub ends: [Option<u32>; 4],
}

impl Reference {
    pub fn new(settings: &Scenario) -> Self {
        Self {
            scripts: (0..settings.players.len())
                .map(|i| Script::new(settings, i, 1024))
                .collect(),
            ends: [None; 4],
        }
    }

    pub fn actual(&self, n: u32) -> TickInputs<Controls> {
        let mut clients = Vec::new();
        let mut membership_changes = Vec::new();
        for (i, script) in self.scripts.iter().enumerate() {
            match self.ends[i] {
                Some(end) if end == n => membership_changes.push(MembershipChange::Left(IDS[i])),
                Some(end) if end < n => (),
                _ => clients.push(ClientInput {
                    client: IDS[i],
                    input: script.inputs[n as usize].clone(),
                }),
            }
        }
        clients.sort_by_key(|entry| entry.client);
        membership_changes.sort_by_key(|change| match change {
            MembershipChange::Left(id) | MembershipChange::Joined(id) => *id,
        });
        TickInputs {
            clients,
            membership_changes,
        }
    }

    pub fn forecast(&self, view: &View, n: u32) -> TickInputs<Controls> {
        let mut clients = Vec::new();
        let mut membership_changes = Vec::new();
        for i in [3, 1, 0, 2] {
            if i >= self.scripts.len() {
                continue;
            }
            let Stream { until, closed } = view[i];
            if closed && until <= n {
                if n == until {
                    membership_changes.push(MembershipChange::Left(IDS[i]));
                }
                continue;
            }

            let inputs = &self.scripts[i].inputs;
            let input = if n < until {
                inputs[n as usize].clone()
            } else {
                match inputs[..until as usize].last() {
                    Some(actual) => Controls {
                        number: actual.number + 1,
                        held: actual.held,
                        shot: None,
                    },
                    None => Controls::default(),
                }
            };
            clients.push(ClientInput {
                client: IDS[i],
                input,
            });
        }
        TickInputs {
            clients,
            membership_changes,
        }
    }
}

pub type Shot = (ClientId, u32);

/// Include the identity of every shooter and the order of simultaneous departures.
pub fn play(mut state: u128, frame: &TickInputs<Controls>) -> u128 {
    let mut add = |word: u64| {
        state = state
            .wrapping_mul(0x100000001b3)
            .wrapping_add(u128::from(word));
    };
    add(frame.membership_changes.len() as u64);
    for change in &frame.membership_changes {
        match change {
            MembershipChange::Left(id) => {
                add(0);
                add(id.0);
            }
            MembershipChange::Joined(id) => {
                add(1);
                add(id.0);
            }
        }
    }
    add(frame.clients.len() as u64);
    for entry in &frame.clients {
        add(entry.client.0);
        add(entry.input.number.into());
        add(entry.input.held.into());
        add(entry.input.shot.map_or(0, |n| u64::from(n) + 1));
    }
    state
}
