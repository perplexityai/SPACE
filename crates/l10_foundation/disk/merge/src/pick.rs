//! The pick of the run of neighbor layers that a merge writes as one layer.

use std::cmp::Reverse;
use std::collections::HashSet;

use uuid::Uuid;

/// The most layers a list may hold. The disk engine's `ComboIndex` takes at
/// most this many read-only layers.
pub const MAX_LAYERS: usize = 255;

/// What the pick needs to know about one layer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Layer {
    pub id: Uuid,
    /// Bytes of the layer's file.
    pub size: u64,
    /// A checkpoint names this layer, so that a rollback can cut the list back
    /// to it. Such a layer is never merged.
    pub holds_point: bool,
}

/// The numbers that steer the pick.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Settings {
    /// A list of this many layers or fewer is left as it is.
    pub start_above: usize,
    /// The next older layer joins a run only if its size is at most this many
    /// times the sum of the sizes already in the run.
    pub size_factor: u64,
    /// A list of this many layers or more is picked without the size rule.
    pub size_rule_off_from: usize,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            start_above: 64,
            size_factor: 4,
            size_rule_off_from: 200,
        }
    }
}

impl Settings {
    /// Refuses a `size_factor` of 0, and a `start_above` that is not below
    /// `size_rule_off_from`.
    pub fn check(&self) -> Result<(), PickError> {
        if self.size_factor == 0 {
            return Err(PickError::SizeFactorZero);
        }
        if self.start_above >= self.size_rule_off_from {
            return Err(PickError::StartNotBelowSizeRuleOff {
                start_above: self.start_above,
                size_rule_off_from: self.size_rule_off_from,
            });
        }
        Ok(())
    }
}

/// Neighbor layers to merge: at least 2.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Run {
    /// Position in the list of the oldest layer of the run.
    pub first: usize,
    /// Ids of the run, oldest first.
    pub ids: Vec<Uuid>,
}

/// Why a list or the settings were refused.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum PickError {
    #[error("{count} layers, and a list holds at most {MAX_LAYERS}")]
    TooManyLayers { count: usize },
    #[error("layer {id} is in the list twice")]
    DuplicateId { id: Uuid },
    #[error("size_factor must be at least 1")]
    SizeFactorZero,
    #[error("start_above {start_above} must be below size_rule_off_from {size_rule_off_from}")]
    StartNotBelowSizeRuleOff {
        start_above: usize,
        size_rule_off_from: usize,
    },
}

/// A run that may win.
#[derive(Debug, Clone, Copy)]
struct Candidate {
    first: usize,
    count: usize,
    /// Exact: `MAX_LAYERS` sizes of `u64::MAX` stay far below `u128::MAX`.
    sum: u128,
}

/// Picks the run to merge from `layers`, the list of one disk, oldest first.
///
/// The run with the most layers wins, then the smaller sum of sizes, then the
/// newer run. The sums are exact, so this holds for sizes of any `u64`. `None`
/// means that there is nothing to merge.
pub fn pick_run(layers: &[Layer], settings: &Settings) -> Result<Option<Run>, PickError> {
    settings.check()?;
    if layers.len() > MAX_LAYERS {
        return Err(PickError::TooManyLayers {
            count: layers.len(),
        });
    }
    let mut ids = HashSet::with_capacity(layers.len());
    if let Some(twice) = layers.iter().find(|layer| !ids.insert(layer.id)) {
        return Err(PickError::DuplicateId { id: twice.id });
    }
    if layers.len() <= settings.start_above {
        return Ok(None);
    }
    let size_factor = (layers.len() < settings.size_rule_off_from).then_some(settings.size_factor);
    // The newest layer is never part of a run, so no run starts there.
    let best = (0..layers.len().saturating_sub(1))
        .map(|start| grow(layers, start, size_factor))
        .filter(|candidate| candidate.count >= 2)
        .max_by_key(|candidate| (candidate.count, Reverse(candidate.sum), candidate.first));
    Ok(best.map(|run| Run {
        first: run.first,
        ids: layers
            .iter()
            .skip(run.first)
            .take(run.count)
            .map(|layer| layer.id)
            .collect(),
    }))
}

/// Grows a run from the layer at `start` toward older layers, up to a layer
/// with a point or, when `size_factor` is set, one that is too large.
fn grow(layers: &[Layer], start: usize, size_factor: Option<u64>) -> Candidate {
    let mut run = Candidate {
        first: start + 1,
        count: 0,
        sum: 0,
    };
    for layer in layers.iter().take(start + 1).rev() {
        let too_large = run.count > 0
            && size_factor.is_some_and(|factor| {
                u128::from(layer.size) > u128::from(factor).saturating_mul(run.sum)
            });
        if layer.holds_point || too_large {
            break;
        }
        run.first -= 1;
        run.count += 1;
        run.sum += u128::from(layer.size);
    }
    run
}

#[cfg(test)]
mod tests;
