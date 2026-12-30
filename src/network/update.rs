use crate::{
    ClientId, Tick,
    admission::{Key, Period, Slot},
};

/// Move every update to [`crate::Rollback::advance_tick`] exactly once, in
/// order. An authority run carries its decisions even if the game inputs
/// happen to match the predictions.
#[derive(Debug)]
#[must_use]
pub struct NetworkUpdate<I>(pub(crate) Fact<I>);

impl<I> NetworkUpdate<I> {
    pub(crate) fn inputs(key: Key, start: Tick, values: Vec<I>) -> Self {
        Self(Fact::Inputs {
            key,
            start,
            values,
            decisions: Vec::new(),
        })
    }

    pub(crate) fn left(key: Key, end: Tick) -> Self {
        Self(Fact::Left { key, end })
    }

    /// Inspect a handoff for diagnostics. Use the simulation batch to play it.
    pub fn view(&self) -> Update<'_, I> {
        match &self.0 {
            Fact::Inputs {
                key, start, values, ..
            } => Update::Inputs {
                client: key.id,
                start: *start,
                values,
            },
            Fact::Left { key, end } => Update::Left {
                client: key.id,
                end: *end,
            },
            Fact::Admitted(slot) => Update::Admitted {
                client: slot.marker.key.id,
                latest: slot.latest,
            },
            Fact::Through(t) => Update::Through(*t),
            Fact::Live => Update::Live,
        }
    }

    /// Decisions in an authority run: (client, deciding input, join tick,
    /// first tick requiring a transmitted input). An empty interval still
    /// has a decision but causes no simulation membership change.
    pub fn activations(&self) -> impl Iterator<Item = (ClientId, Tick, Tick, Tick)> + '_ {
        let periods = match &self.0 {
            Fact::Inputs { decisions, .. } => decisions.as_slice(),
            _ => &[],
        };
        periods
            .iter()
            .filter_map(|p| Some((p.key.id, p.announced?, p.join, p.first)))
    }
}

/// A borrowed view of a [`NetworkUpdate`].
#[derive(Debug)]
pub enum Update<'a, I> {
    /// Actual transmitted inputs, without gaps or duplicates.
    Inputs {
        client: ClientId,
        start: Tick,
        values: &'a [I],
    },
    /// Exclusive end after all transmitted inputs and guaranteed defaults.
    Left { client: ClientId, end: Tick },
    /// The authority owes an announcement if it can still meet the deadline.
    Admitted { client: ClientId, latest: Tick },
    /// Complete historical inputs up to this exclusive boundary.
    Through(Tick),
    /// Subsequent inputs come from the playing mesh and departure repairs.
    Live,
}

#[derive(Debug)]
pub(crate) enum Fact<I> {
    Inputs {
        key: Key,
        start: Tick,
        values: Vec<I>,
        decisions: Vec<Period>,
    },
    Left {
        key: Key,
        end: Tick,
    },
    Admitted(Slot),
    Through(Tick),
    Live,
}
