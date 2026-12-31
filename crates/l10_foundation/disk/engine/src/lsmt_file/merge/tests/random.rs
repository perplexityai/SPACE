//! The model, run with steps from a seeded generator. After each merge every volume is read
//! and compared with the read before the merge and with the oracle.
//!
//! Without a setting the test runs three fixed seeds. `SPACE_DISK_MERGE_MODEL_SEED` gives one
//! other seed and `SPACE_DISK_MERGE_MODEL_STEPS` another count of steps. A failure prints the
//! seed and the step.

use super::model::{MAX_LAYERS, Merged, SealForm, Volume, merge_and_check};
use std::cell::Cell;

const SEED_VAR: &str = "SPACE_DISK_MERGE_MODEL_SEED";
const STEPS_VAR: &str = "SPACE_DISK_MERGE_MODEL_STEPS";
const SEEDS: [u64; 3] = [1, 0x5eed_0002, 0xd15c_0003];
const STEPS: usize = 2000;

/// The sectors of the device.
const DEVICE: u32 = 4096;
/// The most volumes that live at one time: one parent and its forks.
const VOLUMES: usize = 4;
/// The most layers of a list of the test. The newest is never merged, so a run has at most
/// one layer less.
const LIST: usize = MAX_LAYERS - 1;

/// SplitMix64: small, and the same numbers on every platform.
struct Generator(u64);

impl Generator {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    /// A number below `bound`.
    fn below(&mut self, bound: usize) -> usize {
        usize::try_from(self.next() % u64::try_from(bound).unwrap()).unwrap()
    }

    /// A range of the device: short, on a grid of 64 sectors so that ranges meet and cover
    /// each other, long, or up to the end of the device.
    fn range(&mut self) -> (u64, u32) {
        let device = usize::try_from(DEVICE).unwrap();
        let (offset, length) = match self.below(10) {
            0..5 => (self.below(device), 1 + self.below(32)),
            5..8 => (64 * self.below(device / 64), 64 * (1 + self.below(4))),
            8 => (self.below(device), 1 + self.below(device / 2)),
            _ => (device - 1 - self.below(64), device),
        };
        let length = length.min(device - offset);
        (
            u64::try_from(offset).unwrap(),
            u32::try_from(length).unwrap(),
        )
    }
}

#[derive(Debug, Clone, Copy)]
enum Step {
    Write,
    Discard,
    Seal,
    Merge,
    Point,
    DropPoint,
    Rollback,
    Fork,
}

const KINDS: [Step; 8] = [
    Step::Write,
    Step::Discard,
    Step::Seal,
    Step::Merge,
    Step::Point,
    Step::DropPoint,
    Step::Rollback,
    Step::Fork,
];

/// How often each step of `KINDS` comes, of 100. The run changes its line every 250 steps:
/// a mix, long lists with few merges, and many merges.
const WEIGHTS: [[usize; 8]; 3] = [
    [38, 14, 22, 12, 4, 3, 3, 4],
    [30, 12, 44, 3, 3, 3, 2, 3],
    [30, 12, 20, 28, 3, 3, 1, 3],
];

fn pick(generator: &mut Generator, weights: &[usize; 8]) -> Step {
    let mut left = generator.below(weights.iter().sum());
    for (kind, weight) in KINDS.iter().zip(weights) {
        if left < *weight {
            return *kind;
        }
        left -= weight;
    }
    Step::Write
}

/// What a run did, to see that it reached the cases that matter.
#[derive(Debug, Default)]
struct Totals {
    seals: usize,
    points: usize,
    rollbacks: usize,
    forks: usize,
    merges: usize,
    longest_run: usize,
    longest_list: usize,
    merges_at_the_bottom: usize,
    merges_with_an_empty_layer: usize,
    merges_beside_a_fork: usize,
    hidden_sectors: usize,
    zero_mappings: usize,
    copy_pieces: usize,
}

impl Totals {
    fn count(&mut self, merged: &Merged, volumes: usize) {
        self.merges += 1;
        self.longest_run = self.longest_run.max(merged.run);
        self.merges_at_the_bottom += usize::from(merged.at_bottom);
        self.merges_with_an_empty_layer += usize::from(merged.empty_layers > 0);
        self.merges_beside_a_fork += usize::from(volumes > 1);
        self.hidden_sectors += merged.hidden;
        self.zero_mappings += merged.plan.mappings.iter().filter(|m| m.zeroed).count();
        self.copy_pieces += merged.plan.copies.len();
    }

    fn add(&mut self, other: &Totals) {
        self.seals += other.seals;
        self.points += other.points;
        self.rollbacks += other.rollbacks;
        self.forks += other.forks;
        self.merges += other.merges;
        self.longest_run = self.longest_run.max(other.longest_run);
        self.longest_list = self.longest_list.max(other.longest_list);
        self.merges_at_the_bottom += other.merges_at_the_bottom;
        self.merges_with_an_empty_layer += other.merges_with_an_empty_layer;
        self.merges_beside_a_fork += other.merges_beside_a_fork;
        self.hidden_sectors += other.hidden_sectors;
        self.zero_mappings += other.zero_mappings;
        self.copy_pieces += other.copy_pieces;
    }
}

/// Prints the seed and the step when the test fails.
struct Failure {
    seed: u64,
    steps: usize,
    step: Cell<usize>,
}

impl Drop for Failure {
    fn drop(&mut self) {
        if std::thread::panicking() {
            let (seed, steps, step) = (self.seed, self.steps, self.step.get());
            eprintln!(
                "the merge model failed at step {step} of {steps} with seed {seed}; \
                 run it again with {SEED_VAR}={seed} {STEPS_VAR}={steps}"
            );
        }
    }
}

fn run(seed: u64, steps: usize) -> Totals {
    let failure = Failure {
        seed,
        steps,
        step: Cell::new(0),
    };
    let mut generator = Generator(seed);
    let mut volumes = vec![Volume::new(DEVICE)];
    let mut totals = Totals::default();
    let mut weights = &WEIGHTS[0];

    for step in 0..steps {
        failure.step.set(step);
        if step % 250 == 0 {
            weights = &WEIGHTS[generator.below(WEIGHTS.len())];
        }
        let which = generator.below(volumes.len());
        match pick(&mut generator, weights) {
            Step::Write => {
                let (offset, length) = generator.range();
                volumes[which].write(offset, length);
            }
            Step::Discard => {
                let (offset, length) = generator.range();
                volumes[which].discard(offset, length);
            }
            Step::Seal => {
                if volumes[which].layers() == LIST {
                    continue;
                }
                let form = match generator.below(2) {
                    0 => SealForm::AsDumped,
                    _ => SealForm::Compressed,
                };
                volumes[which].seal(form);
                volumes[which].check_read("after a seal");
                totals.seals += 1;
                totals.longest_list = totals.longest_list.max(volumes[which].layers());
            }
            Step::Merge => {
                let runs = volumes[which].runs();
                if runs.is_empty() {
                    continue;
                }
                let (first, most) = runs[generator.below(runs.len())];
                let count = 2 + generator.below(most - 1);
                let start = first + generator.below(most - count + 1);
                let merged = merge_and_check(&mut volumes, which, start, count);
                totals.count(&merged, volumes.len());
            }
            Step::Point => {
                totals.points += usize::from(volumes[which].take_point());
            }
            Step::DropPoint => {
                let points = volumes[which].points();
                if points.is_empty() {
                    continue;
                }
                volumes[which].drop_point(points[generator.below(points.len())]);
            }
            Step::Rollback => {
                let points = volumes[which].points();
                if points.is_empty() {
                    continue;
                }
                volumes[which].rollback(points[generator.below(points.len())]);
                volumes[which].check_read("after a rollback");
                totals.rollbacks += 1;
            }
            Step::Fork => {
                let child = volumes[which].fork();
                if volumes.len() < VOLUMES {
                    volumes.push(child);
                } else {
                    // The oldest volume stays; a fork takes the place of another one.
                    let place = 1 + generator.below(VOLUMES - 1);
                    volumes[place] = child;
                }
                totals.forks += 1;
            }
        }
    }
    for volume in &volumes {
        volume.check_read("at the end");
    }
    println!("seed {seed}, {steps} steps: {totals:?}");
    totals
}

fn setting<T: std::str::FromStr>(name: &str) -> Option<T> {
    let value = std::env::var(name).ok()?;
    match value.parse() {
        Ok(value) => Some(value),
        Err(_) => panic!("{name}={value} is not a number"),
    }
}

/// Writes, discards, seals, merges, points, rollbacks and forks in an order that a seed
/// gives. Each merge takes neighbors of one list, never the newest layer and never a layer
/// with a point, and after it every list reads as before and as the oracle says.
#[test]
fn a_merge_keeps_what_every_list_reads() {
    let seed: Option<u64> = setting(SEED_VAR);
    let steps: Option<usize> = setting(STEPS_VAR);
    let seeds = seed.map_or(SEEDS.to_vec(), |seed| vec![seed]);

    let mut totals = Totals::default();
    for seed in seeds {
        totals.add(&run(seed, steps.unwrap_or(STEPS)));
    }

    if seed.is_none() && steps.is_none() {
        // The fixed seeds reach the cases that the test is for. These numbers are far below
        // what the three runs give.
        assert!(totals.merges >= 100, "{totals:?}");
        assert!(totals.longest_run >= 5, "{totals:?}");
        assert!(totals.merges_at_the_bottom >= 10, "{totals:?}");
        assert!(totals.merges_with_an_empty_layer >= 1, "{totals:?}");
        assert!(totals.merges_beside_a_fork >= 50, "{totals:?}");
        assert!(totals.hidden_sectors >= 1000, "{totals:?}");
        assert!(totals.zero_mappings >= 100, "{totals:?}");
        assert!(totals.rollbacks >= 5, "{totals:?}");
    }
}
