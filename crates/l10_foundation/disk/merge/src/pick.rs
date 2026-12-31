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
    /// Mappings in the layer's index.
    pub mappings: u64,
    /// The digest of the layer's file is not known; such a layer is never
    /// merged.
    pub unproven: bool,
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
    /// The start by the sum of the mappings, for a list of `start_above`
    /// layers or fewer. Off when `None`.
    pub mappings: Option<MappingsStart>,
}

/// The start of a merge by the mappings of a list.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MappingsStart {
    /// A run is picked when the mappings of all layers sum to more than this.
    pub start_above: u64,
    /// How many per cent fewer mappings than its run the merged layer must
    /// have to be built, from 1 to 100.
    pub least_gain_per_cent: u8,
}

/// Which start gave a run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Start {
    /// The list has more than `start_above` layers.
    Layers,
    /// The mappings of a shorter list sum to more than their start.
    Mappings,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            start_above: 64,
            size_factor: 4,
            size_rule_off_from: 200,
            mappings: None,
        }
    }
}

impl Settings {
    /// Refuses a `size_factor` of 0, a `start_above` that is not below
    /// `size_rule_off_from`, and a `least_gain_per_cent` outside 1 to 100.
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
        if let Some(start) = self.mappings
            && !(1..=100).contains(&start.least_gain_per_cent)
        {
            return Err(PickError::GainOutOfRange {
                per_cent: start.least_gain_per_cent,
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
    /// Sum of the mappings of the run.
    pub mappings: u64,
    pub by: Start,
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
    #[error("least_gain_per_cent {per_cent} must be from 1 to 100")]
    GainOutOfRange { per_cent: u8 },
    #[error("the mappings of the list sum to more than a u64 holds")]
    MappingsOverflow,
}

/// A run that may win.
#[derive(Debug, Clone, Copy)]
struct Candidate {
    first: usize,
    count: usize,
    /// Exact: `MAX_LAYERS` sizes of `u64::MAX` stay far below `u128::MAX`.
    sum: u128,
    /// Does not pass the sum of the list, which was checked to fit.
    mappings: u64,
}

/// Picks the run to merge from `layers`, the list of one disk, oldest first.
///
/// A list of more than `start_above` layers is picked by their count: the run
/// with the most layers wins, then the smaller sum of sizes, then the newer
/// run. The sums are exact, so this holds for sizes of any `u64`.
///
/// A shorter list is picked only if `mappings` is set and all its mappings sum
/// to more than that start. The size rule is off then: the run with the most
/// mappings wins, then the run with more layers, then the newer run.
///
/// `None` means that there is nothing to merge.
pub fn pick_run(layers: &[Layer], settings: &Settings) -> Result<Option<Run>, PickError> {
    pick_run_where(layers, settings, |_| true)
}

/// [`pick_run`] among the runs whose newest layer, by its position, passes
/// `may_be_newest`.
pub(crate) fn pick_run_where(
    layers: &[Layer],
    settings: &Settings,
    may_be_newest: impl Fn(usize) -> bool,
) -> Result<Option<Run>, PickError> {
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
    let total = layers
        .iter()
        .try_fold(0_u64, |sum, layer| sum.checked_add(layer.mappings))
        .ok_or(PickError::MappingsOverflow)?;
    let by = if layers.len() > settings.start_above {
        Start::Layers
    } else if settings
        .mappings
        .is_some_and(|start| total > start.start_above)
    {
        Start::Mappings
    } else {
        return Ok(None);
    };
    let size_factor = (by == Start::Layers && layers.len() < settings.size_rule_off_from)
        .then_some(settings.size_factor);
    // The newest layer is never part of a run, so no run starts there.
    let candidates = (0..layers.len().saturating_sub(1))
        .filter(|&newest| may_be_newest(newest))
        .map(|start| grow(layers, start, size_factor))
        .filter(|candidate| candidate.count >= 2);
    let best = match by {
        Start::Layers => candidates.max_by_key(|run| (run.count, Reverse(run.sum), run.first)),
        Start::Mappings => candidates.max_by_key(|run| (run.mappings, run.count, run.first)),
    };
    Ok(best.map(|run| Run {
        first: run.first,
        ids: layers
            .iter()
            .skip(run.first)
            .take(run.count)
            .map(|layer| layer.id)
            .collect(),
        mappings: run.mappings,
        by,
    }))
}

/// Whether a merged layer of `merged_mappings` mappings has at least
/// `least_gain_per_cent` per cent fewer than the `run_mappings` of its run.
pub fn gains_enough(run_mappings: u64, merged_mappings: u64, least_gain_per_cent: u8) -> bool {
    let kept_per_cent = 100_u8.saturating_sub(least_gain_per_cent);
    u128::from(merged_mappings) * 100 <= u128::from(run_mappings) * u128::from(kept_per_cent)
}

/// Grows a run from the layer at `start` toward older layers, up to a layer
/// with a point, an unproven one or, when `size_factor` is set, one that is
/// too large.
fn grow(layers: &[Layer], start: usize, size_factor: Option<u64>) -> Candidate {
    let mut run = Candidate {
        first: start + 1,
        count: 0,
        sum: 0,
        mappings: 0,
    };
    for layer in layers.iter().take(start + 1).rev() {
        let too_large = run.count > 0
            && size_factor.is_some_and(|factor| {
                u128::from(layer.size) > u128::from(factor).saturating_mul(run.sum)
            });
        if layer.holds_point || layer.unproven || too_large {
            break;
        }
        run.first -= 1;
        run.count += 1;
        run.sum += u128::from(layer.size);
        run.mappings += layer.mappings;
    }
    run
}

#[cfg(test)]
mod tests;
